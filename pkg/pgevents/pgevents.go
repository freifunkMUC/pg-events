package pgevents

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib" // the database/sql driver used for the DDL
	"github.com/sirupsen/logrus"
)

// channel is the one every trigger notifies on. See "What the notifications
// expose" in the README.
const channel = "pgevents_event"

// pingInterval is how long the listener waits for a notification before it
// makes sure the connection is still there. A var so the tests can shorten it.
var pingInterval = time.Minute

// pingTimeout bounds that check: a connection that does not answer in this
// long is treated as gone, and the listener reconnects.
var pingTimeout = 10 * time.Second

// connectTimeout bounds one attempt to connect, for each host the connection
// string names, unless the connection string sets connect_timeout itself. It
// also bounds the LISTEN that follows. A var so the tests can shorten it.
var connectTimeout = 30 * time.Second

// The delays between reconnection attempts, doubling from one to the next.
var (
	minReconnectDelay = time.Second
	maxReconnectDelay = time.Minute
)

// lockTimeout is how long one attempt to install a trigger waits for the lock
// on the table, and lockRetryDelay how long it then leaves the table alone.
// See attach. Vars so the tests can shorten them.
var (
	lockTimeout    = 2 * time.Second
	lockRetryDelay = time.Second
)

// lockNotAvailable is the SQLSTATE of a lock_timeout that ran out.
const lockNotAvailable = "55P03"

// Listener receives the notifications of the triggers that Attach installs
// and hands them to the callbacks. It holds one connection that listens and a
// second one, opened when needed, that installs the function and the triggers.
//
// The connection that listens needs a session of its own on the server. A
// pooler in transaction mode, such as PgBouncer with pool_mode=transaction,
// accepts the LISTEN and then delivers nothing, without any error: point the
// connection string at the server itself or at a pool in session mode.
type Listener struct {
	closeOnce sync.Once
	closeErr  error
	// cancel ends the goroutine that listens; done is closed once it has.
	cancel context.CancelFunc
	done   chan struct{}

	// db installs the function and the triggers; config opens the connection
	// that listens, which cannot come from a pool - it has to stay the same
	// connection for as long as it listens.
	db     *sql.DB
	config *pgx.ConnConfig

	// mu guards the callbacks: they may be registered while notifications
	// are already being delivered.
	mu                 sync.RWMutex
	eventCallbacks     []OnEvent
	reconnectCallbacks []OnReconnect
}

// TableEvent says that a table changed.
//
// Treat it as a hint, not as data. Postgres lets every role that may connect
// to the database send a notification with any content on the channel, and
// table privileges play no part in that. An application that acts on Table,
// Action or Data as they arrive acts on what anybody may have sent. Take the
// event as the reason to look, and read what matters from the table.
type TableEvent struct {
	// Table is the table that was attached. For a partitioned table that is
	// the table itself, whichever partition the row is in.
	Table string `json:"table"`
	// Schema is the schema of that table. It is empty in events from triggers
	// that an application built with v0.6.2 or older installed.
	Schema string `json:"schema"`
	// Partition is the partition the row is in, if the attached table is a
	// partitioned one, and empty otherwise. A row that moves from one
	// partition to another is reported as a DELETE in the first and an
	// INSERT in the second.
	Partition string `json:"partition"`
	Action    string `json:"action"`
	Data      string `json:"data"`
	// Truncated is set when the event carries no row: it did not fit into a
	// NOTIFY payload (8000 bytes), or the trigger was installed with
	// AttachWithoutRow. Data is empty then; read the row from the table if
	// you need it.
	Truncated bool `json:"truncated"`
}

// Action is a kind of table change a trigger reports.
type Action string

const (
	Insert Action = "INSERT"
	Update Action = "UPDATE"
	Delete Action = "DELETE"
)

// OnEvent is called for every notification on the channel: for all attached
// tables, also those attached by other applications in the same database.
// All callbacks get the same *TableEvent; do not change it.
type OnEvent func(*TableEvent)

// OnReconnect is called after the listener replaced a broken connection and
// listens again. Notifications sent in between are gone.
type OnReconnect func()

// OpenListener connects, installs the notify function and starts listening.
// The context bounds that work - connecting to a database that is not there
// fails when it runs out - and nothing after it: the listener runs until
// Close, whatever becomes of the context.
//
// Every attempt to connect, now and when the listener reconnects later, ends
// after connect_timeout from the connection string, or after 30 seconds if
// the connection string sets none.
func OpenListener(ctx context.Context, connectionString string) (*Listener, error) {
	config, err := pgx.ParseConfig(connectionString)
	if err != nil {
		return nil, parseFailure(err)
	}

	// A connection attempt needs a limit of its own. Without one, an attempt
	// that reaches something which accepts the connection and then says
	// nothing - a frozen proxy, a server stopped in its tracks - never ends,
	// and the listener would wait on it instead of trying again.
	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = connectTimeout
	}

	db := stdlib.OpenDB(*config)

	if err := installFunction(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to create postgres notify function: %w", err)
	}
	if err := dropUnusedLegacyFunction(ctx, db); err != nil {
		// Nothing depends on this: it is tidying up, and the next start
		// tries again.
		logrus.Debugf("pgevents left the notify function of older versions in place: %v", err)
	}

	// The listener's own context, which Close cancels. It is deliberately not
	// derived from the one above: that one is about getting started.
	listenCtx, cancel := context.WithCancel(context.Background())
	l := &Listener{
		cancel: cancel,
		done:   make(chan struct{}),
		db:     db,
		config: config,
	}

	// The first connection is made here rather than in the background, so that
	// a connection that cannot be made is an error from OpenListener instead
	// of a line in the log every few seconds.
	conn, err := l.connect(ctx)
	if err != nil {
		cancel()
		_ = db.Close()
		return nil, err
	}

	go l.listen(listenCtx, conn)

	return l, nil
}

// parseFailure is the error for a connection string that cannot be parsed.
//
// The error of pgx quotes the connection string with the password blanked
// out, which it can only do where it recognises the password: in a string it
// could not parse, that is a guess, and "password = secret" or a quoted
// password with an escaped quote come through as they are. Errors end up in
// logs, so this one carries no part of the connection string - only which of
// the fixed reasons pgx gave. For the same reason it does not wrap the error
// of pgx, whose ConnString field holds the whole string.
func parseFailure(err error) error {
	reason := "it is neither a valid URL nor valid keyword/value pairs"
	text := err.Error()
	for _, known := range parseFailures {
		// pgx writes: cannot parse `<connection string>`: <reason> ...
		if strings.Contains(text, "`: "+known) {
			reason = known
		}
	}
	for _, known := range parseFailureDetails {
		if strings.HasSuffix(text, "("+known+")") {
			reason = known
		}
	}
	return fmt.Errorf("failed to parse the connection string: %s", reason)
}

// parseFailures are the reasons pgx gives that say what is wrong without
// repeating a value from the connection string, and parseFailureDetails the
// more precise ones it may add in parentheses at the end.
var (
	parseFailures = []string{
		"failed to parse as URL",
		"failed to parse as keyword/value",
		"invalid port",
		"invalid connect_timeout",
		"invalid sslcertmode",
		"failed to configure TLS",
		"failed to read service",
		"invalid require_auth",
		"invalid min_protocol_version",
		"invalid max_protocol_version",
		"unknown target_session_attrs value",
		"unknown channel_binding value",
		"could not match",
	}
	parseFailureDetails = []string{
		"sslmode is invalid",
		"invalid keyword/value",
		"unterminated quoted string in connection info string",
	}
)

// Attach installs a trigger on table that reports inserts, updates and deletes.
// TRUNCATE is not reported, nor are writes made while triggers are switched
// off (session_replication_role = replica, as some restores and logical
// replication do).
//
// The role needs the TRIGGER privilege on the table. A table that already has
// the trigger is left alone. Installing or changing it waits for transactions
// that wrote to the table and are still open, in short attempts, until the
// context ends; give the context a deadline.
func (l *Listener) Attach(ctx context.Context, table string) error {
	return l.AttachActions(ctx, table, Insert, Update, Delete)
}

// AttachActions installs a trigger on table that reports only the given
// actions. Every reported change is broadcast to every listening connection,
// so leaving out actions the application ignores saves that work.
//
// A table has a single pg-events trigger: attaching it again, with the same or
// other actions, replaces the previous one.
func (l *Listener) AttachActions(ctx context.Context, table string, actions ...Action) error {
	ordered, err := normalizeActions(actions)
	if err != nil {
		return fmt.Errorf("failed to attach listener: %w", err)
	}
	return l.attach(ctx, table, ordered, true)
}

// AttachWithoutRow installs a trigger that reports a change without the row in
// it: Data is empty and Truncated is set, as for a row too large to send. Read
// the row from the table when you need it.
//
// Use it for tables whose contents must not travel: a notification reaches
// every connection that listens on the channel, and table privileges do not
// apply to it. See "What the notifications expose" in the README.
func (l *Listener) AttachWithoutRow(ctx context.Context, table string, actions ...Action) error {
	ordered, err := normalizeActions(actions)
	if err != nil {
		return fmt.Errorf("failed to attach listener: %w", err)
	}
	return l.attach(ctx, table, ordered, false)
}

// attach installs the trigger unless the table already has exactly that one.
//
// Installing it needs a lock on the table that waits for transactions which
// wrote to it and are still open, and everybody who wants to write queues up
// behind whoever waits. So each attempt waits only for lockTimeout, steps
// aside for lockRetryDelay to let the queue drain, and tries again until the
// context ends.
func (l *Listener) attach(ctx context.Context, table string, actions []Action, withRow bool) error {
	locked := false
	for {
		err := l.attachOnce(ctx, table, actions, withRow)
		if err == nil {
			return nil
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
			locked = true
		} else if !locked || ctx.Err() == nil {
			return fmt.Errorf("failed to attach listener: %w", err)
		}
		// The context can also end in the middle of an attempt. If earlier
		// attempts found the table locked, that is still the reason to give.
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to attach listener: the table stayed locked by other transactions: %w", err)
		case <-time.After(lockRetryDelay):
		}
	}
}

func (l *Listener) attachOnce(ctx context.Context, table string, actions []Action, withRow bool) error {
	return inSetupTransaction(ctx, l.db, func(tx *sql.Tx) error {
		// The name the catalog has for the table goes into the trigger, see
		// the notify function. A table that is not there is left to CREATE
		// TRIGGER to complain about.
		_, name := splitQualified(table)
		name, schema := identifierName(name), ""
		err := tx.QueryRowContext(ctx, attachedTable, identifier(table)).Scan(&name, &schema)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		arguments := triggerArguments(withRow, name, schema)

		// Nearly every start finds the trigger of the start before. Leaving it
		// alone takes no lock on the table at all.
		var installed int
		err = tx.QueryRowContext(ctx, triggerIsInstalled,
			identifier(table), rawTriggerName(table), NotifyFunction+"()",
			triggerType(actions), storedArguments(arguments),
		).Scan(&installed)
		if err != nil {
			return err
		}
		if installed == 1 {
			return nil
		}

		// SET LOCAL lasts until the end of this transaction. The value cannot
		// be a parameter; it is a number of this package.
		timeout := fmt.Sprintf("SET LOCAL lock_timeout = %d", lockTimeout.Milliseconds())
		if _, err := tx.ExecContext(ctx, timeout); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, createTrigger(table, actions, arguments))
		return err
	})
}

// normalizeActions validates actions and puts them in a stable order.
func normalizeActions(actions []Action) ([]Action, error) {
	if len(actions) == 0 {
		return nil, errors.New("no actions given")
	}
	wanted := map[Action]bool{}
	for _, action := range actions {
		switch action {
		case Insert, Update, Delete:
			wanted[action] = true
		default:
			return nil, fmt.Errorf("unknown action %q", action)
		}
	}
	var ordered []Action
	for _, action := range []Action{Insert, Update, Delete} {
		if wanted[action] {
			ordered = append(ordered, action)
		}
	}
	return ordered, nil
}

// installFunction creates the notify function unless it is there already.
// Leaving an unchanged function alone means a role that does not own it can
// still start, and the start changes nothing in the catalog.
func installFunction(ctx context.Context, db *sql.DB) error {
	return inSetupTransaction(ctx, db, func(tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
			return err
		}
		if err := checkServerVersion(version); err != nil {
			return err
		}

		var source string
		err := tx.QueryRowContext(ctx, functionSource, NotifyFunction+"()").Scan(&source)
		if err == nil && source == notifyFunctionBody {
			return nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		_, err = tx.ExecContext(ctx, createFunction())
		return err
	})
}

// checkServerVersion refuses servers that lack CREATE OR REPLACE TRIGGER, which
// would otherwise show as a syntax error in Attach. version is
// server_version_num, e.g. 150004 for 15.4.
func checkServerVersion(version int) error {
	if version < minServerVersion {
		return fmt.Errorf("pg-events needs PostgreSQL %d or newer, this server is %d.%d",
			minServerVersion/10000, version/10000, version%10000)
	}
	return nil
}

// minServerVersion is PostgreSQL 14, as server_version_num.
const minServerVersion = 140000

// dropUnusedLegacyFunction removes the function of v0.6.2 and older once no
// trigger calls it.
//
// The triggers move to NotifyFunction one by one as their tables are attached
// again, so on the first start of a new version the old function is still in
// use and stays; a later start finds it unused. An application of an older
// version that starts after that simply installs it again. A trigger the
// application created itself with the old name keeps the function alive for
// as long as it exists.
func dropUnusedLegacyFunction(ctx context.Context, db *sql.DB) error {
	return inSetupTransaction(ctx, db, func(tx *sql.Tx) error {
		var signature string
		err := tx.QueryRowContext(ctx, unusedLegacyFunction, legacyNotifyFunction+"()").Scan(&signature)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// signature is how Postgres itself writes the function's name
		_, err = tx.ExecContext(ctx, "DROP FUNCTION "+signature)
		return err
	})
}

// inSetupTransaction runs work in one transaction while holding a
// transaction-scoped advisory lock, so applications starting at the same time
// do not install the function or triggers concurrently. The lock is released
// with the transaction, whatever happens.
func inSetupTransaction(ctx context.Context, db *sql.DB, work func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", setupLockKey); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := work(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// OnEvent registers a callback for events. Callbacks run one after the other
// on the goroutine that receives, in the order Postgres delivers: the order in
// which the transactions committed. A callback that blocks holds up all later
// events, the check of the connection and Close; hand long work to a goroutine
// of your own.
//
// Events that arrive before a callback is registered are not kept. Register
// first and read the tables after that, or a change in between is missed.
func (l *Listener) OnEvent(cb OnEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.eventCallbacks = append(l.eventCallbacks, cb)
}

// OnReconnect registers a callback for the moment after a reconnect. Whoever
// keeps a copy of the data has to read it again then. Events that arrive on
// the new connection are delivered after the callback has returned.
func (l *Listener) OnReconnect(cb OnReconnect) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reconnectCallbacks = append(l.reconnectCallbacks, cb)
}

// connect opens a connection of its own and starts listening on the channel.
func (l *Listener) connect(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, l.config)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}
	listenCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if _, err := conn.Exec(listenCtx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("failed to listen to postgres events: %w", err)
	}
	return conn, nil
}

// listen delivers notifications until the listener is closed. A connection
// that breaks is replaced, and the reconnect callbacks are told: notifications
// sent while there was none are gone, so whoever keeps a copy of the data has
// to read it again.
func (l *Listener) listen(ctx context.Context, conn *pgx.Conn) {
	defer close(l.done)
	defer func() {
		if conn != nil {
			l.disconnect(conn)
		}
	}()

	for {
		if conn == nil {
			var err error
			conn, err = l.reconnect(ctx)
			if err != nil {
				return // the listener was closed while it was reconnecting
			}
			logrus.Info("pgevents reconnected to postgres")
			l.emitReconnect()
		}

		if l.receive(ctx, conn) {
			continue
		}

		l.disconnect(conn)
		conn = nil
		if ctx.Err() != nil {
			return
		}
	}
}

// receive waits for one notification and reports whether the connection can
// keep being used.
func (l *Listener) receive(ctx context.Context, conn *pgx.Conn) bool {
	// The wait is bounded so that a quiet connection is checked now and then:
	// one that went away without a FIN would otherwise be waited on forever.
	// A wait that runs out leaves the connection usable - pgx only discards it
	// on errors that are not timeouts.
	waitCtx, cancel := context.WithTimeout(ctx, pingInterval)
	notification, err := conn.WaitForNotification(waitCtx)
	cancel()

	switch {
	case err == nil:
		logrus.Debugf("received data from channel: %s", notification.Channel)
		l.emitEvent(notification)
		return true

	case ctx.Err() != nil:
		return false

	case pgconn.Timeout(err):
		logrus.Debug("no events received for a while: checking the connection")
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()
		if err := conn.Ping(pingCtx); err != nil {
			logrus.Warn(fmt.Errorf("pgevents lost its postgres connection: %w", err))
			return false
		}
		return true

	default:
		logrus.Warn(fmt.Errorf("pgevents lost its postgres connection: %w", err))
		return false
	}
}

// reconnect opens a new connection, waiting longer between attempts as they
// keep failing. It returns an error only when the listener was closed.
func (l *Listener) reconnect(ctx context.Context) (*pgx.Conn, error) {
	delay := minReconnectDelay
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}

		conn, err := l.connect(ctx)
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		logrus.Warn(fmt.Errorf("pgevents failed to reconnect to postgres: %w", err))
		if delay *= 2; delay > maxReconnectDelay {
			delay = maxReconnectDelay
		}
	}
}

// disconnect closes a connection that will not be used again. The listener's
// own context may be cancelled by then, which is why closing does not use it.
func (l *Listener) disconnect(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	if err := conn.Close(ctx); err != nil {
		logrus.Debugf("closing the postgres connection: %v", err)
	}
}

func (l *Listener) emitEvent(notification *pgconn.Notification) {
	event := &TableEvent{}

	if err := json.Unmarshal([]byte(notification.Payload), event); err != nil {
		logrus.Error(fmt.Errorf("failed to unmarshal table event: %w", err))
		return
	}

	// copy under the lock and call outside it, so a callback may register
	// further callbacks without deadlocking
	l.mu.RLock()
	callbacks := append([]OnEvent(nil), l.eventCallbacks...)
	l.mu.RUnlock()

	for _, cb := range callbacks {
		safely(func() { cb(event) })
	}
}

func (l *Listener) emitReconnect() {
	l.mu.RLock()
	callbacks := append([]OnReconnect(nil), l.reconnectCallbacks...)
	l.mu.RUnlock()

	for _, cb := range callbacks {
		safely(cb)
	}
}

// safely runs a callback of the application. A panic in one used to end the
// goroutine that delivers events, which left the listener connected and
// silent: no further event reached any callback, and nothing said why.
func safely(cb func()) {
	defer func() {
		if r := recover(); r != nil {
			logrus.Errorf("pgevents: a callback panicked: %v\n%s", r, debug.Stack())
		}
	}()
	cb()
}

// Close stops delivering events and closes the connections. It waits until a
// callback that is currently running has returned, so it must not be called
// from inside a callback. Calling it more than once is safe.
func (l *Listener) Close() error {
	l.closeOnce.Do(func() {
		l.cancel()
		<-l.done
		l.closeErr = l.db.Close()
	})
	return l.closeErr
}
