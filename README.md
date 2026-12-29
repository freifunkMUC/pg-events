# pg-events

This is a small library for using Postgres LISTEN/NOTIFY to subscribe
to table change events.

When a row is inserted, updated or deleted postgres will notify
your application and your custom callbacks will be invoked allowing
you to respond to the event anyway you like.

The row is provided to your callback as a JSON string.

Here's a quick example:

```golang
func main() {
	connectionString := "host=localhost port=5432 ..."

	// connect to postgres. The context bounds getting started, not the
	// listener's life: it runs until Close.
	listener, err := pgevents.OpenListener(context.Background(), connectionString)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	// attach the listener to 1 or more table(s)
	if err := listener.Attach(context.Background(), "my_table"); err != nil {
		log.Fatal(err)
	}

	// attach 1 or more callback(s)
	listener.OnEvent(func(event *pgevents.TableEvent) {
		fmt.Printf("received event: %v\n", event)
	})
}
```

## Choosing which changes are reported

`Attach` reports inserts, updates and deletes. Every reported change is broadcast
to every listening connection, so if your application ignores some of them, attach
only the ones you need:

```golang
listener.AttachActions(ctx, "my_table", pgevents.Insert, pgevents.Delete)
```

A table has one pg-events trigger; attaching it again replaces the previous one.

## Large rows

Postgres rejects NOTIFY payloads of 8000 bytes or more. Instead of letting that
error abort your write, pg-events then sends the event without the row: `Data` is
empty and `Truncated` is `true`. Read the row from the table if you need it.

## What the notifications expose

A notification reaches **every connection that listens on the channel**, and Postgres does not apply
table privileges to it. A user who may connect to the database but may not read the table still sees
every row it writes:

```
postgres=> SELECT * FROM leaktest;
ERROR:  permission denied for table leaktest

postgres=> LISTEN pgevents_event;
Asynchronous notification "pgevents_event" with payload
"{"table":"leaktest","action":"INSERT","data":"{\"id\":1,\"secret\":\"...\"}"}" received
```

That is how LISTEN/NOTIFY works, not something this library can grant or deny. What follows from it:

- Treat a table you attach as readable by anyone who may connect to that database.
- Applications sharing a database also receive each other's events, since the channel is one.

For a table whose contents must not travel, attach it without the row:

```golang
listener.AttachWithoutRow(ctx, "my_table", pgevents.Insert, pgevents.Update)
```

The event then says which table changed and how, `Data` is empty and `Truncated` is set - the same
shape as for a row too large to send. Read the row from the table when you need it, as whatever user
your application connects as.

## Table names

A name that is a valid unquoted SQL identifier is folded to lower case, exactly as
Postgres does, so `Attach(ctx, "MyTable")` refers to `mytable`. Names that need quoting,
such as ones with spaces or reserved words like `user`, work as given. To refer to a
case-sensitive table, pass the name in double quotes: `Attach(ctx, "\"MyTable\"")`.

A name may name its schema: `Attach(ctx, "reporting.events")`, and each part is quoted on its
own. A dot inside a quoted name stays part of the name, so `Attach(ctx, "\"reports.2026\"")`
refers to one table.

A partitioned table is attached as a whole. `Table` is the table you attached and
`Partition` the partition the row is in; a row that moves to another partition is
reported as a `DELETE` in the first and an `INSERT` in the second. `Schema` is the
schema of the attached table.

## Connections

The listener keeps one connection of its own for `LISTEN`, because a connection
that listens cannot be shared or handed back to a pool. When it breaks - a server
restart, a network that drops the flow - the listener reconnects by itself, waiting
longer between attempts up to a minute, and then calls the `OnReconnect` callbacks:
notifications sent while there was no connection are gone, so whatever keeps a copy
of the data has to read it again. A connection nothing arrives on is checked once a
minute, so one that went away silently is noticed rather than waited on forever.

An attempt to connect that gets no answer is given up after `connect_timeout` from
the connection string, or after 30 seconds if it sets none, and the next one follows.

`OpenListener` connects before it returns, so a database that cannot be reached is
an error you get there and not a line in the log every few seconds.

## Running several applications against one database

`OpenListener` and `Attach` install their function and trigger under an advisory
lock, so several instances starting at the same time do not fail on each other's
changes. Applications using an older pg-events version do not take that lock; during
a rolling upgrade from one, a start can still fail once and succeed on retry.

### Different versions side by side

During a rolling upgrade, and after a rollback, applications built with different
versions of pg-events share the database. Each version installs and calls a notify
function of its own (`pgevents_notify_event_v2` for this one), so an older
application that starts later cannot change what the triggers of a newer one send.

A table still has one trigger, `<table>_events`, whichever version attached it
last: no change is reported twice, and replacing the trigger loses none. An older
application that attaches a table points that trigger back to its own function and
to what it asked for - with the row, if that is how it attaches - until a newer
one attaches the table again.

The function of v0.6.2 and older, `pgevents_notify_event`, is dropped by
`OpenListener` once no trigger calls it and the role owns it; in practice at the
second start after the upgrade. An older application that starts later installs
it again. If such a start falls between an older application's `OpenListener` and
its `Attach`, that `Attach` fails once.

If you install triggers of your own that call the function, use the constant
`pgevents.NotifyFunction` for its name. A trigger that still names
`pgevents_notify_event` keeps working on a database that has that function, and
keeps it from being dropped, but a new database no longer gets it.

Calling `OnEvent`, `OnReconnect` and `Close` concurrently with event delivery is
safe, and `Close` may be called more than once. Do not call `Close` from inside a
callback: it waits for running callbacks to return.

A callback that panics is logged with its stack and the listener carries on, so one
broken handler does not leave the application connected and silent.

## Tests

The tests need a real Postgres. `run-database.sh` starts one in Docker and prints
the command to run them.
