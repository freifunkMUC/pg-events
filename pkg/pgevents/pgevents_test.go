package pgevents

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	neturl "net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// These tests need a real Postgres server, e.g. started with run-database.sh:
// PGEVENTS_TEST_DATABASE_URL="postgres://postgres:development@localhost:5432/postgres?sslmode=disable"
func testDatabase(t *testing.T) string {
	t.Helper()
	url := os.Getenv("PGEVENTS_TEST_DATABASE_URL")
	if url == "" {
		// In CI a missing database must not look like passing tests.
		if os.Getenv("CI") != "" {
			t.Fatal("PGEVENTS_TEST_DATABASE_URL not set")
		}
		t.Skip("PGEVENTS_TEST_DATABASE_URL not set")
	}
	return url
}

func openListener(t *testing.T, url string) *Listener {
	t.Helper()
	l, err := OpenListener(context.Background(), url)
	if err != nil {
		t.Fatalf("OpenListener: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func exec(t *testing.T, url string, statements ...string) {
	t.Helper()
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// uniqueTable returns a table name no other test uses and drops it afterwards.
func uniqueTable(t *testing.T, url string) string {
	t.Helper()
	name := fmt.Sprintf("pgevents_test_%d", time.Now().UnixNano())
	exec(t, url, fmt.Sprintf("CREATE TABLE %s (id serial PRIMARY KEY, name text)", name))
	t.Cleanup(func() { exec(t, url, "DROP TABLE IF EXISTS "+name) })
	return name
}

func collect(l *Listener) (func() []*TableEvent, *sync.Mutex) {
	var mu sync.Mutex
	var events []*TableEvent
	l.OnEvent(func(e *TableEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	})
	return func() []*TableEvent {
		mu.Lock()
		defer mu.Unlock()
		return append([]*TableEvent(nil), events...)
	}, &mu
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Several applications starting at the same time all install the notify
// function. CREATE OR REPLACE FUNCTION run concurrently fails in Postgres with
// "tuple concurrently updated", which used to abort the application's start.
func TestConcurrentOpenListener(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)

	const replicas = 8
	for round := 0; round < 5; round++ {
		var wg sync.WaitGroup
		errs := make(chan error, replicas)
		for i := 0; i < replicas; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				l, err := OpenListener(context.Background(), url)
				if err != nil {
					errs <- err
					return
				}
				defer l.Close()
				if err := l.Attach(context.Background(), table); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("round %d: %v", round, err)
		}
	}
}

func TestAttachNotifiesInsertUpdateDelete(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)

	exec(t, url,
		fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table),
		fmt.Sprintf("UPDATE %s SET name = 'b'", table),
		fmt.Sprintf("DELETE FROM %s", table),
	)
	waitFor(t, "three events", func() bool { return len(events()) == 3 })

	var actions []string
	for _, e := range events() {
		actions = append(actions, e.Action)
	}
	if got := strings.Join(actions, ","); got != "INSERT,UPDATE,DELETE" {
		t.Errorf("actions = %s", got)
	}
}

// Rows larger than NOTIFY's payload limit used to make the write itself fail,
// because the trigger error aborts the INSERT or UPDATE.
func TestOversizedRowDoesNotBreakWrites(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)

	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(fmt.Sprintf("INSERT INTO %s (name) VALUES ($1)", table), strings.Repeat("x", 10000)); err != nil {
		t.Fatalf("a large row must still be writable: %v", err)
	}

	waitFor(t, "an event for the large row", func() bool { return len(events()) == 1 })
	e := events()[0]
	if e.Action != "INSERT" || e.Table != table {
		t.Errorf("event = %+v", e)
	}
	if !e.Truncated || e.Data != "" {
		t.Errorf("a row too large for NOTIFY must arrive truncated without data, got Truncated=%v len(Data)=%d", e.Truncated, len(e.Data))
	}
}

func TestAttachQuotesTableNames(t *testing.T) {
	url := testDatabase(t)
	name := fmt.Sprintf("PgEvents Mixed %d", time.Now().UnixNano())
	exec(t, url, fmt.Sprintf(`CREATE TABLE "%s" (id serial PRIMARY KEY)`, name))
	t.Cleanup(func() { exec(t, url, fmt.Sprintf(`DROP TABLE IF EXISTS "%s"`, name)) })

	l := openListener(t, url)
	if err := l.Attach(context.Background(), name); err != nil {
		t.Fatalf("Attach(%q): %v", name, err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	url := testDatabase(t)
	l, err := OpenListener(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = l.Close()
		_ = l.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a second Close blocked")
	}
}

// Registering callbacks while notifications are already being delivered must
// be safe: OpenListener starts delivering before the caller can add callbacks,
// and the README registers them afterwards.
func TestOnEventWhileEventsArrive(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	stop := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = db.Exec(fmt.Sprintf("INSERT INTO %s (name) VALUES ('x')", table))
			}
		}
	}()

	for i := 0; i < 200; i++ {
		l.OnEvent(func(*TableEvent) {})
		l.OnReconnect(func() {})
		time.Sleep(time.Millisecond)
	}
	close(stop)
	<-writerDone
}

func TestAttachActionsReportsOnlyThoseActions(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	// attaching again replaces the trigger instead of adding a second one
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}
	if err := l.AttachActions(context.Background(), table, Delete, Insert); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)

	exec(t, url,
		fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table),
		fmt.Sprintf("UPDATE %s SET name = 'b'", table),
		fmt.Sprintf("DELETE FROM %s", table),
	)
	waitFor(t, "insert and delete", func() bool { return len(events()) >= 2 })
	time.Sleep(300 * time.Millisecond) // give a stray UPDATE event time to show up

	var actions []string
	for _, e := range events() {
		actions = append(actions, e.Action)
	}
	if got := strings.Join(actions, ","); got != "INSERT,DELETE" {
		t.Errorf("actions = %s, want INSERT,DELETE", got)
	}
}

func TestAttachActionsRejectsInvalidInput(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.AttachActions(context.Background(), table); err == nil {
		t.Error("no actions must be an error")
	}
	if err := l.AttachActions(context.Background(), table, "TRUNCATE"); err == nil {
		t.Error("an unknown action must be an error")
	}
}

// Earlier versions interpolated the table name unquoted, so Postgres folded it
// to lower case. Callers relying on that must keep working.
func TestAttachKeepsUnquotedNameFolding(t *testing.T) {
	url := testDatabase(t)
	name := fmt.Sprintf("PgEventsFolded%d", time.Now().UnixNano())
	exec(t, url, fmt.Sprintf("CREATE TABLE %s (id serial PRIMARY KEY)", name)) // folded to lower case
	t.Cleanup(func() { exec(t, url, "DROP TABLE IF EXISTS "+name) })

	l := openListener(t, url)
	if err := l.Attach(context.Background(), name); err != nil {
		t.Fatalf("Attach(%q) of an unquoted mixed-case table: %v", name, err)
	}
	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s DEFAULT VALUES", name))
	waitFor(t, "an event", func() bool { return len(events()) == 1 })
	if want := strings.ToLower(name); events()[0].Table != want {
		t.Errorf("table = %q, want %q", events()[0].Table, want)
	}
}

func TestIdentifier(t *testing.T) {
	for in, want := range map[string]string{
		"devices":            `"devices"`,
		"MyTable":            `"mytable"`,
		"user":               `"user"`,
		"with space":         `"with space"`,
		`"CaseKept"`:         `"CaseKept"`,
		`"has ""quote"" in"`: `"has ""quote"" in"`,
		`odd"name`:           `"odd""name"`,
	} {
		if got := identifier(in); got != want {
			t.Errorf("identifier(%q) = %s, want %s", in, got, want)
		}
	}
	if got := triggerName("MyTable"); got != `"mytable_events"` {
		t.Errorf("triggerName = %s", got)
	}
}

// A panic in a callback used to end the goroutine that delivers events: the
// listener stayed connected and silent, and nothing said why.
func TestCallbackPanicDoesNotStopDelivery(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	listener := openListener(t, url)

	if err := listener.Attach(context.Background(), table); err != nil {
		t.Fatalf("Attach: %v", err)
	}

	listener.OnEvent(func(*TableEvent) { panic("a callback of the application") })
	events, _ := collect(listener)

	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('first')", table))
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('second')", table))

	waitFor(t, "the events after a panicking callback", func() bool { return len(events()) >= 2 })
}

// A table whose contents must not travel: the notification says that something
// changed and nothing about what.
func TestAttachWithoutRowLeavesTheRowOut(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	listener := openListener(t, url)

	if err := listener.AttachWithoutRow(context.Background(), table, Insert); err != nil {
		t.Fatalf("AttachWithoutRow: %v", err)
	}
	events, _ := collect(listener)

	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a-secret')", table))

	waitFor(t, "an event without the row", func() bool { return len(events()) == 1 })
	event := events()[0]
	if event.Data != "" {
		t.Errorf("the event carries the row: %q", event.Data)
	}
	if !event.Truncated {
		t.Error("the event does not say that the row is missing")
	}
	if event.Action != "INSERT" || event.Table != table {
		t.Errorf("event = %+v, want the insert on %s", event, table)
	}
}

// Attaching with the row again replaces the trigger, so a table does not stay
// silent because it once was attached without it.
func TestAttachAfterAttachWithoutRowReportsTheRowAgain(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	listener := openListener(t, url)

	if err := listener.AttachWithoutRow(context.Background(), table, Insert); err != nil {
		t.Fatalf("AttachWithoutRow: %v", err)
	}
	if err := listener.Attach(context.Background(), table); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	events, _ := collect(listener)

	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('visible')", table))

	waitFor(t, "an event with the row", func() bool { return len(events()) == 1 })
	if event := events()[0]; !strings.Contains(event.Data, "visible") || event.Truncated {
		t.Errorf("event = %+v, want the row back", event)
	}
}

// A table in another schema used to be unreachable: the whole name was quoted
// as one identifier, and Postgres reported a relation that does not exist.
func TestAttachSchemaQualifiedTable(t *testing.T) {
	url := testDatabase(t)
	schema := fmt.Sprintf("pgevents_schema_%d", time.Now().UnixNano())
	exec(t, url, fmt.Sprintf("CREATE SCHEMA %s", schema))
	t.Cleanup(func() { exec(t, url, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema)) })
	exec(t, url, fmt.Sprintf("CREATE TABLE %s.rows (id serial PRIMARY KEY, name text)", schema))

	listener := openListener(t, url)
	if err := listener.Attach(context.Background(), schema+".rows"); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	events, _ := collect(listener)

	exec(t, url, fmt.Sprintf("INSERT INTO %s.rows (name) VALUES ('in-a-schema')", schema))

	waitFor(t, "an event for the table in another schema", func() bool { return len(events()) == 1 })
	if event := events()[0]; event.Table != "rows" || !strings.Contains(event.Data, "in-a-schema") {
		t.Errorf("event = %+v, want the insert on the table in the schema", event)
	}
}

func TestSplitQualified(t *testing.T) {
	for _, tc := range []struct{ in, schema, name string }{
		{"devices", "", "devices"},
		{"public.devices", "public", "devices"},
		{`"My Schema"."My Table"`, `"My Schema"`, `"My Table"`},
		// a dot inside quotes belongs to the name
		{`"reports.2026"`, "", `"reports.2026"`},
	} {
		schema, name := splitQualified(tc.in)
		if schema != tc.schema || name != tc.name {
			t.Errorf("splitQualified(%q) = %q, %q, want %q, %q", tc.in, schema, name, tc.schema, tc.name)
		}
	}
}

// The connection can go away: a server restart, a firewall that forgets the
// flow, a network blip. The listener has to come back on its own, say so - the
// notifications sent meanwhile are gone - and keep delivering.
func TestListenerReconnects(t *testing.T) {
	url := testDatabase(t)

	previous := minReconnectDelay
	minReconnectDelay = 50 * time.Millisecond
	t.Cleanup(func() { minReconnectDelay = previous })

	table := uniqueTable(t, url)
	listener := openListener(t, url)
	if err := listener.Attach(context.Background(), table); err != nil {
		t.Fatalf("Attach: %v", err)
	}

	var reconnects atomic.Int32
	listener.OnReconnect(func() { reconnects.Add(1) })
	events, _ := collect(listener)

	// the connection that listens is the one whose last query was the LISTEN
	exec(t, url, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE query LIKE 'LISTEN%' AND pid <> pg_backend_pid()`)

	waitFor(t, "the listener to reconnect", func() bool { return reconnects.Load() > 0 })

	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('after-the-reconnect')", table))
	waitFor(t, "an event after the reconnect", func() bool { return len(events()) > 0 })

	if event := events()[0]; !strings.Contains(event.Data, "after-the-reconnect") {
		t.Errorf("event = %+v, want the row written after the reconnect", event)
	}
}

// holdOpen runs statement in a transaction that stays open until the test
// ends, the way a backup or a slow request keeps its locks.
func holdOpen(t *testing.T, url string, statement string) {
	t.Helper()
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tx.Rollback()
		_ = db.Close()
	})
	if _, err := tx.Exec(statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// Every start attaches its tables again. That used to drop and create the
// trigger, which needs the table exclusively: it waited for the end of any
// transaction that had read the table - a pg_dump holds one for the whole
// backup - and every other query on the table queued up behind it.
func TestAttachAgainDoesNotWaitForReaders(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}
	holdOpen(t, url, "SELECT count(*) FROM "+table)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.Attach(ctx, table); err != nil {
		t.Errorf("attaching the same trigger again: %v", err)
	}
	// a trigger that does change is replaced without shutting readers out
	if err := l.AttachWithoutRow(ctx, table, Insert); err != nil {
		t.Errorf("attaching a changed trigger: %v", err)
	}

	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table))
	waitFor(t, "the event of the replaced trigger", func() bool { return len(events()) == 1 })
	if event := events()[0]; !event.Truncated {
		t.Errorf("event = %+v, want one without the row", event)
	}
}

// An unchanged trigger is left alone even while somebody writes to the table.
func TestAttachAgainDoesNotWaitForWriters(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.AttachActions(context.Background(), table, Insert, Delete); err != nil {
		t.Fatal(err)
	}
	holdOpen(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('uncommitted')", table))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// the same actions in another order are the same trigger
	if err := l.AttachActions(ctx, table, Delete, Insert); err != nil {
		t.Errorf("attaching the same trigger again: %v", err)
	}
}

// Replacing a trigger has to wait for open transactions that wrote to the
// table. While it waits, new writers queue up behind it, so it must not wait
// in one piece: it gives up after a moment, lets them through and tries again.
func TestAttachLetsWritersThroughWhileItWaits(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}

	previousTimeout, previousDelay := lockTimeout, lockRetryDelay
	lockTimeout, lockRetryDelay = 200*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { lockTimeout, lockRetryDelay = previousTimeout, previousDelay })

	holdOpen(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('uncommitted')", table))

	attached := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		attached <- l.AttachWithoutRow(ctx, table, Insert)
	}()

	// give the attach time to start waiting, then write as any client would
	time.Sleep(500 * time.Millisecond)
	start := time.Now()
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('meanwhile')", table))
	if waited := time.Since(start); waited > 2*time.Second {
		t.Errorf("a write waited %s behind the attach", waited)
	}

	err := <-attached
	if err == nil || !strings.Contains(err.Error(), "stayed locked") {
		t.Errorf("Attach = %v, want an error that says the table stayed locked", err)
	}
}

// Once the other transaction is over, the attach that was waiting gets through.
func TestAttachSucceedsWhenTheLockIsReleased(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)

	previousTimeout, previousDelay := lockTimeout, lockRetryDelay
	lockTimeout, lockRetryDelay = 100*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { lockTimeout, lockRetryDelay = previousTimeout, previousDelay })

	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(fmt.Sprintf("INSERT INTO %s (name) VALUES ('first')", table)); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(700*time.Millisecond, func() { _ = tx.Commit() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.Attach(ctx, table); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if got := triggerCount(t, url, table); got != 1 {
		t.Errorf("%d triggers on the table, want 1", got)
	}
}

// A trigger somebody disabled is not "already there": attaching the table
// has always brought it back.
func TestAttachEnablesADisabledTrigger(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}
	exec(t, url, fmt.Sprintf("ALTER TABLE %s DISABLE TRIGGER %s_events", table, table))
	if err := l.Attach(context.Background(), table); err != nil {
		t.Fatal(err)
	}

	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table))
	waitFor(t, "an event from the trigger that was disabled", func() bool { return len(events()) == 1 })
}

func triggerCount(t *testing.T, url string, table string) int {
	t.Helper()
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	err = db.QueryRow("SELECT count(*) FROM pg_trigger WHERE tgrelid = to_regclass($1) AND NOT tgisinternal", table).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	return count
}

// What OpenListener of v0.5.0 runs: the function under the name it had up to
// v0.6.2, with a body that does not know about "norow".
const functionOfV050 = `
	CREATE OR REPLACE FUNCTION pgevents_notify_event() RETURNS TRIGGER AS $$
	DECLARE
		data json;
	BEGIN
		IF (TG_OP = 'DELETE') THEN data = row_to_json(OLD); ELSE data = row_to_json(NEW); END IF;
		PERFORM pg_notify('pgevents_event',
			json_build_object('table', TG_TABLE_NAME, 'action', TG_OP, 'data', data::text)::text);
		RETURN NULL;
	END;
	$$ LANGUAGE plpgsql`

func functionExists(t *testing.T, url string, name string) bool {
	t.Helper()
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var exists bool
	if err := db.QueryRow("SELECT to_regprocedure($1) IS NOT NULL", name+"()").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

// Applications built with different versions of this package run against one
// database during a rolling upgrade and after a rollback. Each installs the
// notify function when it starts, and while all of them used one name, an
// older one that started last replaced what the triggers of the others do:
// tables attached without the row had their rows broadcast again.
func TestOlderVersionDoesNotChangeWhatATriggerSends(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.AttachWithoutRow(context.Background(), table, Insert); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)

	exec(t, url, functionOfV050) // an application with v0.5.0 starts
	t.Cleanup(func() { exec(t, url, "DROP FUNCTION IF EXISTS pgevents_notify_event() CASCADE") })

	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('must-not-travel')", table))
	waitFor(t, "the event", func() bool { return len(events()) == 1 })
	if event := events()[0]; !event.Truncated || event.Data != "" {
		t.Errorf("event = %+v, want one without the row", event)
	}
}

// A table attached by v0.6.2 or older has a trigger that calls the function
// under its old name. Attaching it with this version moves that trigger: the
// table must not end up with two, which would report every change twice.
func TestTriggerOfAnOlderVersionIsMoved(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	exec(t, url, functionOfV050, fmt.Sprintf(
		"CREATE TRIGGER %s_events AFTER INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW EXECUTE PROCEDURE pgevents_notify_event()",
		table, table))
	t.Cleanup(func() { exec(t, url, "DROP FUNCTION IF EXISTS pgevents_notify_event() CASCADE") })

	l := openListener(t, url)
	if !functionExists(t, url, legacyNotifyFunction) {
		t.Fatal("the function of the older version was dropped while a trigger still called it")
	}
	if err := l.AttachWithoutRow(context.Background(), table, Insert, Update, Delete); err != nil {
		t.Fatal(err)
	}
	if got := triggerCount(t, url, table); got != 1 {
		t.Fatalf("%d triggers on the table, want 1", got)
	}

	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table))
	waitFor(t, "the event", func() bool { return len(events()) >= 1 })
	time.Sleep(300 * time.Millisecond) // a second trigger would have reported by now
	if got := events(); len(got) != 1 || !got[0].Truncated {
		t.Errorf("events = %d, first = %+v, want exactly one without the row", len(got), got[0])
	}

	// Nothing calls the old function any more, so the next start removes it.
	_ = openListener(t, url)
	if functionExists(t, url, legacyNotifyFunction) {
		t.Error("the unused function of the older version is still there after another start")
	}
}

// The body of the notify function and the version in its name belong
// together. If this fails because the body was changed: count
// notifyFunctionVersion and NotifyFunction up, then put the new sum here.
func TestNotifyFunctionVersionFollowsItsBody(t *testing.T) {
	const version, sum = 2, "e23bde7c796318a2"
	got := fmt.Sprintf("%x", sha256.Sum256([]byte(notifyFunctionBody)))[:16]
	if notifyFunctionVersion != version || got != sum {
		t.Errorf("notify function: version %d with body %s, this test knows version %d with body %s",
			notifyFunctionVersion, got, version, sum)
	}
	if want := fmt.Sprintf("%s_v%d", legacyNotifyFunction, notifyFunctionVersion); NotifyFunction != want {
		t.Errorf("NotifyFunction = %q, want %q", NotifyFunction, want)
	}
}

// A role that does not own the notify function can still open a listener:
// the function is only written when it is missing or differs.
func TestOpenListenerLeavesAnUnchangedFunctionAlone(t *testing.T) {
	url := testDatabase(t)
	_ = openListener(t, url)

	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var before, after string
	const version = "SELECT xmin::text FROM pg_proc WHERE oid = to_regprocedure($1)"
	if err := db.QueryRow(version, NotifyFunction+"()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	_ = openListener(t, url)
	if err := db.QueryRow(version, NotifyFunction+"()").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Error("the second OpenListener wrote the function again")
	}
}

// silentProxy forwards connections to the database until it is told to go
// silent: from then on it still accepts connections and never answers them,
// like a frozen load balancer or a server that was stopped in its tracks.
type silentProxy struct {
	listener net.Listener
	upstream string
	silent   atomic.Bool

	mu    sync.Mutex
	conns []net.Conn
}

// proxyTo starts a silentProxy in front of the database of url and returns it
// with a connection string that goes through it.
func proxyTo(t *testing.T, url string) (*silentProxy, string) {
	t.Helper()
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	upstream := net.JoinHostPort(config.Host, fmt.Sprint(config.Port))
	if !strings.Contains(url, upstream) {
		t.Skipf("cannot put a proxy in front of the database: %s is not in the connection string", upstream)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &silentProxy{listener: listener, upstream: upstream}
	t.Cleanup(func() {
		_ = listener.Close()
		p.cut()
	})
	go p.serve()
	return p, strings.Replace(url, upstream, listener.Addr().String(), 1)
}

func (p *silentProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.keep(client)
		if p.silent.Load() {
			continue
		}
		server, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.keep(server)
		go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
		go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
	}
}

func (p *silentProxy) keep(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns = append(p.conns, conn)
}

// cut closes every connection made so far.
func (p *silentProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
}

// A reconnect can reach something that accepts the connection and then says
// nothing. Such an attempt had no time limit unless the connection string set
// connect_timeout: the listener waited on it for good, tried nothing else and
// logged nothing more, also after the database was reachable again.
func TestReconnectGivesUpOnASilentServer(t *testing.T) {
	proxy, url := proxyTo(t, testDatabase(t))

	previousDelay, previousTimeout := minReconnectDelay, connectTimeout
	minReconnectDelay, connectTimeout = 50*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { minReconnectDelay, connectTimeout = previousDelay, previousTimeout })

	listener := openListener(t, url)
	var reconnects atomic.Int32
	listener.OnReconnect(func() { reconnects.Add(1) })

	proxy.silent.Store(true)
	proxy.cut()
	time.Sleep(time.Second) // by now the listener is in an attempt nobody answers
	if got := reconnects.Load(); got != 0 {
		t.Fatalf("%d reconnects through a proxy that answers nothing", got)
	}

	proxy.silent.Store(false)
	waitFor(t, "the listener to reconnect once the server answers again", func() bool { return reconnects.Load() > 0 })
}

// The first connection is bounded the same way, also when the caller's
// context has no deadline.
func TestOpenListenerGivesUpOnASilentServer(t *testing.T) {
	proxy, url := proxyTo(t, testDatabase(t))
	proxy.silent.Store(true)

	previous := connectTimeout
	connectTimeout = 300 * time.Millisecond
	t.Cleanup(func() { connectTimeout = previous })

	done := make(chan error, 1)
	go func() {
		l, err := OpenListener(context.Background(), url)
		if err == nil {
			_ = l.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Error("OpenListener succeeded through a proxy that answers nothing")
		}
	case <-time.After(5 * time.Second):
		t.Error("OpenListener still waits for a server that answers nothing")
	}
}

// A table attached without the row must not have its rows converted to JSON
// only for the result to be thrown away: that reads every column in full on
// every write. The column type here cannot be converted at all, so a write
// succeeds only if nothing tries.
func TestRowIsNotConvertedWhenItIsNotSent(t *testing.T) {
	url := testDatabase(t)
	name := fmt.Sprintf("pgevents_test_%d", time.Now().UnixNano())
	exec(t, url,
		fmt.Sprintf("CREATE TYPE %s_kind AS ENUM ('a')", name),
		fmt.Sprintf(`CREATE FUNCTION %s_json(%s_kind) RETURNS json AS
			$$ BEGIN RAISE EXCEPTION 'the row was converted'; END $$ LANGUAGE plpgsql`, name, name),
		fmt.Sprintf("CREATE CAST (%s_kind AS json) WITH FUNCTION %s_json(%s_kind)", name, name, name),
		fmt.Sprintf("CREATE TABLE %s (id serial PRIMARY KEY, kind %s_kind)", name, name),
	)
	t.Cleanup(func() {
		exec(t, url, "DROP TABLE IF EXISTS "+name, fmt.Sprintf("DROP TYPE IF EXISTS %s_kind CASCADE", name))
	})

	l := openListener(t, url)
	if err := l.AttachWithoutRow(context.Background(), name, Insert, Update, Delete); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)
	exec(t, url,
		fmt.Sprintf("INSERT INTO %s (kind) VALUES ('a')", name),
		fmt.Sprintf("UPDATE %s SET id = id + 1", name),
		fmt.Sprintf("DELETE FROM %s", name),
	)
	waitFor(t, "three events", func() bool { return len(events()) == 3 })
}

// An application's own trigger with a misspelt argument must not send rows.
func TestUnknownTriggerArgumentSendsNoRow(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	exec(t, url, fmt.Sprintf(
		"CREATE TRIGGER %s_own AFTER INSERT ON %s FOR EACH ROW EXECUTE FUNCTION %s('no_row')",
		table, table, NotifyFunction))
	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('must-not-travel')", table))
	waitFor(t, "the event", func() bool { return len(events()) == 1 })
	if event := events()[0]; !event.Truncated || event.Data != "" {
		t.Errorf("event = %+v, want one without the row", event)
	}
}

// A trigger on a partitioned table fires in the partition a row is in, and
// used to report the partition's name as the table: a name the application
// never attached and would not recognise.
func TestPartitionedTableReportsTheAttachedTable(t *testing.T) {
	url := testDatabase(t)
	name := fmt.Sprintf("pgevents_test_%d", time.Now().UnixNano())
	exec(t, url,
		fmt.Sprintf("CREATE TABLE %s (id int, name text) PARTITION BY RANGE (id)", name),
		fmt.Sprintf("CREATE TABLE %s_low PARTITION OF %s FOR VALUES FROM (0) TO (100)", name, name),
		fmt.Sprintf("CREATE TABLE %s_high PARTITION OF %s FOR VALUES FROM (100) TO (200)", name, name),
	)
	t.Cleanup(func() { exec(t, url, "DROP TABLE IF EXISTS "+name) })

	l := openListener(t, url)
	for i := 0; i < 2; i++ { // attaching again must work here as well
		if err := l.Attach(context.Background(), name); err != nil {
			t.Fatal(err)
		}
	}
	events, _ := collect(l)
	exec(t, url,
		fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", name),
		fmt.Sprintf("UPDATE %s SET id = 150", name), // moves the row to the other partition
	)
	waitFor(t, "three events", func() bool { return len(events()) == 3 })

	want := []struct{ action, partition string }{
		{"INSERT", name + "_low"}, {"DELETE", name + "_low"}, {"INSERT", name + "_high"},
	}
	for i, event := range events() {
		if event.Table != name || event.Schema != "public" || event.Action != want[i].action || event.Partition != want[i].partition {
			t.Errorf("event %d = %+v, want %s on table %s in partition %s", i, event, want[i].action, name, want[i].partition)
		}
	}
}

// A table that is not partitioned reports itself, also under a new name.
func TestEventNamesTheTableAndItsSchema(t *testing.T) {
	url := testDatabase(t)
	table := uniqueTable(t, url)
	l := openListener(t, url)
	if err := l.AttachWithoutRow(context.Background(), table, Insert); err != nil {
		t.Fatal(err)
	}
	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table))
	waitFor(t, "the event", func() bool { return len(events()) == 1 })
	if event := events()[0]; event.Table != table || event.Schema != "public" || event.Partition != "" {
		t.Errorf("event = %+v, want table %s in schema public and no partition", event, table)
	}

	renamed := table + "_renamed"
	exec(t, url, fmt.Sprintf("ALTER TABLE %s RENAME TO %s", table, renamed))
	t.Cleanup(func() { exec(t, url, "DROP TABLE IF EXISTS "+renamed) })
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('b')", renamed))
	waitFor(t, "the event after the rename", func() bool { return len(events()) == 2 })
	if event := events()[1]; event.Table != renamed || event.Partition != "" {
		t.Errorf("event = %+v, want table %s and no partition", event, renamed)
	}
}

func TestCheckServerVersion(t *testing.T) {
	for version, ok := range map[int]bool{130014: false, 140000: true, 150004: true, 190000: true} {
		if err := checkServerVersion(version); (err == nil) != ok {
			t.Errorf("checkServerVersion(%d) = %v, want ok=%v", version, err, ok)
		}
	}
	if err := checkServerVersion(130014); err == nil || !strings.Contains(err.Error(), "this server is 13.14") {
		t.Errorf("checkServerVersion(130014) = %v, want it to name the server's version", err)
	}
}

// A connection string that cannot be parsed must not show up in the error,
// which is likely to be logged. pgx blanks out the password where it
// recognises one, and in a string it could not parse that is a guess.
func TestParseErrorDoesNotContainThePassword(t *testing.T) {
	for _, connectionString := range []string{
		"host=localhost password=S3cr3tPw sslmode=bogus",
		"host=localhost password = S3cr3tPw sslmode=bogus",
		`host=localhost password='it\'s S3cr3tPw' sslmode=bogus`,
		"host=localhost user=app password='S3cr3tPw",
		"host=localhost password=S3cr3tPw port=nope",
		"postgres://app:S3cr3tPw@localhost:nope/db",
		"postgres://app:S3cr/3tPw@localhost/db",
		"postgres://app:S3cr3tPw@localhost/db?sslmode=bogus",
		"postgres://app:S3cr3tPw@localhost/db?connect_timeout=soon",
	} {
		_, err := OpenListener(context.Background(), connectionString)
		if err == nil {
			t.Errorf("%q: no error", connectionString)
			continue
		}
		text := err.Error()
		for unwrapped := errors.Unwrap(err); unwrapped != nil; unwrapped = errors.Unwrap(unwrapped) {
			text += fmt.Sprintf(" %+v", unwrapped)
		}
		if strings.Contains(text, "S3cr") || strings.Contains(text, "3tPw") {
			t.Errorf("%q: the error contains the password: %s", connectionString, text)
		}
		if !strings.HasPrefix(text, "failed to parse the connection string: ") {
			t.Errorf("%q: error = %s", connectionString, text)
		}
	}
}

// The error still says what kind of mistake it is.
func TestParseErrorNamesTheReason(t *testing.T) {
	for connectionString, reason := range map[string]string{
		"host=localhost sslmode=bogus":             "sslmode is invalid",
		"host=localhost port=nope":                 "invalid port",
		"host=localhost connect_timeout=soon":      "invalid connect_timeout",
		"host=localhost user='app":                 "unterminated quoted string in connection info string",
		"postgres://app@local host/db":             "failed to parse as URL",
		"host=localhost target_session_attrs=some": "unknown target_session_attrs value",
	} {
		_, err := OpenListener(context.Background(), connectionString)
		if err == nil || !strings.HasSuffix(err.Error(), ": "+reason) {
			t.Errorf("%q: error = %v, want the reason %q", connectionString, err, reason)
		}
	}
}

// Once the notify function is there, a role that owns neither the function
// nor the table can open a listener and attach, also a second time and with a
// changed trigger: the TRIGGER privilege on the table is all it needs.
func TestRoleWithoutOwnershipCanListenAndAttach(t *testing.T) {
	url := testDatabase(t)
	parsed, err := neturl.Parse(url)
	if err != nil || !strings.HasPrefix(parsed.Scheme, "postgres") {
		t.Skip("needs PGEVENTS_TEST_DATABASE_URL as a URL, to connect as another role")
	}
	table := uniqueTable(t, url)
	_ = openListener(t, url) // installs the function as the role of the URL

	role := fmt.Sprintf("pgevents_test_role_%d", time.Now().UnixNano())
	exec(t, url,
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'pgevents-test'", role),
		fmt.Sprintf("GRANT TRIGGER ON %s TO %s", table, role),
	)
	t.Cleanup(func() { exec(t, url, "DROP OWNED BY "+role, "DROP ROLE "+role) })
	parsed.User = neturl.UserPassword(role, "pgevents-test")

	l := openListener(t, parsed.String())
	for i := 0; i < 2; i++ {
		if err := l.Attach(context.Background(), table); err != nil {
			t.Fatalf("Attach number %d: %v", i+1, err)
		}
	}
	if err := l.AttachWithoutRow(context.Background(), table, Insert); err != nil {
		t.Fatalf("attaching a changed trigger: %v", err)
	}

	events, _ := collect(l)
	exec(t, url, fmt.Sprintf("INSERT INTO %s (name) VALUES ('a')", table))
	waitFor(t, "the event", func() bool { return len(events()) == 1 })
}
