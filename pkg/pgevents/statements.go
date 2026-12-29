package pgevents

import (
	"fmt"
	"hash/fnv"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
)

// setupLockKey is the advisory lock that serializes installing the notify
// function and triggers. Postgres cannot run CREATE OR REPLACE FUNCTION for
// the same function concurrently: it fails with "duplicate key value violates
// unique constraint" while the function does not exist yet and with "tuple
// concurrently updated" afterwards. Several applications starting at once hit
// exactly that.
var setupLockKey = func() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("pg-events/setup"))
	return int64(h.Sum64())
}()

// notifyPayloadLimit is the largest NOTIFY payload Postgres accepts; 8000 bytes
// and more fail with "payload string too long".
const notifyPayloadLimit = 7999

// withoutRowArgument is the trigger argument that asks for notifications
// without the row in them.
const withoutRowArgument = "norow"

// withRowArgument asks for the row; so does a trigger without any argument.
const withRowArgument = "row"

// NotifyFunction is the trigger function every trigger of this package calls.
// It is exported for applications that install triggers of their own next to
// the ones Attach installs - one that fires only for some columns, say - and
// want their events to arrive through the same listener:
//
//	CREATE TRIGGER ... FOR EACH ROW EXECUTE FUNCTION pgevents_notify_event_v2('norow')
//
// Use the constant rather than the name: the name changes whenever what the
// function does changes, see notifyFunctionVersion.
const NotifyFunction = "pgevents_notify_event_v2"

// notifyFunctionVersion is the number at the end of NotifyFunction.
//
// Applications built with different versions of this package share a
// database during a rolling upgrade, and after a rollback. Each of them
// installs the function when it starts, so with a single name the one that
// started last decided what every trigger in the database does: one built
// before "norow" existed made the triggers of the others send whole rows
// again. With the version in the name, each version installs and calls its
// own function and leaves the others alone.
//
// So: whenever notifyFunctionBody changes, count this up, and the name with
// it. A test holds the two together.
const notifyFunctionVersion = 2

// legacyNotifyFunction is the name the function had up to v0.6.2.
const legacyNotifyFunction = "pgevents_notify_event"

// notifyFunctionBody is the source of the function, exactly as Postgres keeps
// it in pg_proc.prosrc, which is what installFunction compares it with.
var notifyFunctionBody = fmt.Sprintf(`

		DECLARE
				notification text;
				attached_table text = TG_TABLE_NAME;
				attached_schema text = TG_TABLE_SCHEMA;
				partition text;

		BEGIN

				-- Attach passes the table it was called for as the second and third
				-- argument. A trigger on a partitioned table fires with the name of
				-- the partition the row is in, which is not a name the application
				-- ever attached: report the attached table, and the partition next
				-- to it. A table that merely was renamed since is no partition.
				IF (TG_NARGS > 2 AND (TG_ARGV[1] <> TG_TABLE_NAME OR TG_ARGV[2] <> TG_TABLE_SCHEMA)) THEN
						IF (SELECT relispartition FROM pg_catalog.pg_class WHERE oid = TG_RELID) THEN
								attached_table = TG_ARGV[1];
								attached_schema = TG_ARGV[2];
								partition = TG_TABLE_NAME;
						END IF;
				END IF;

				-- The first trigger argument says whether the row travels: none or
				-- 'row' sends it, 'norow' does not. Anything else is taken as
				-- 'norow', so that a misspelt argument cannot broadcast a table.
				--
				-- The row is only converted when it is going to be sent: converting
				-- reads every column in full, large values included.
				IF (TG_NARGS = 0 OR TG_ARGV[0] = '%s') THEN
						-- DELETE has only the old row, INSERT and UPDATE send the new one.
						-- The row is a JSON string inside the JSON of the notification.
						IF (TG_OP = 'DELETE') THEN
								notification = json_build_object(
																	'table', attached_table,
																	'schema', attached_schema,
																	'partition', partition,
																	'action', TG_OP,
																	'data', row_to_json(OLD)::text)::text;
						ELSE
								notification = json_build_object(
																	'table', attached_table,
																	'schema', attached_schema,
																	'partition', partition,
																	'action', TG_OP,
																	'data', row_to_json(NEW)::text)::text;
						END IF;
				END IF;

				-- Without the row: because the trigger asks for that, or because
				-- NOTIFY rejects payloads of 8000 bytes or more. An error here
				-- would abort the INSERT, UPDATE or DELETE that fired the trigger;
				-- this way the write itself still succeeds.
				IF notification IS NULL OR octet_length(notification) > %d THEN
						notification = json_build_object(
															'table', attached_table,
															'schema', attached_schema,
															'partition', partition,
															'action', TG_OP,
															'data', '',
															'truncated', true)::text;
				END IF;

				PERFORM pg_notify('pgevents_event', notification);

				-- Result is ignored since this is an AFTER trigger
				RETURN NULL;
		END;

	`, withRowArgument, notifyPayloadLimit)

func createFunction() string {
	return fmt.Sprintf("CREATE OR REPLACE FUNCTION %s() RETURNS TRIGGER AS $pgevents$%s$pgevents$ LANGUAGE plpgsql",
		NotifyFunction, notifyFunctionBody)
}

// functionSource reads the source of the function with the given signature,
// found the way a CREATE TRIGGER statement would find it.
const functionSource = `SELECT p.prosrc FROM pg_proc p WHERE p.oid = to_regprocedure($1)`

// unusedLegacyFunction finds the function of v0.6.2 and older once no trigger
// calls it any more, if the current role may drop it. The result is its
// signature, written so that it can be put into a statement.
const unusedLegacyFunction = `
	SELECT p.oid::regprocedure::text FROM pg_proc p
	WHERE p.oid = to_regprocedure($1)
	  AND pg_has_role(p.proowner, 'USAGE')
	  AND NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgfoid = p.oid)`

// createTrigger installs the trigger that reports the given actions on table,
// or replaces the one that is there. CREATE OR REPLACE asks for a lock that
// lets other sessions keep reading the table; DROP TRIGGER would shut them out.
func createTrigger(table string, actions []Action, arguments []string) string {
	events := make([]string, len(actions))
	for i, action := range actions {
		events[i] = string(action)
	}
	literals := make([]string, len(arguments))
	for i, argument := range arguments {
		literals[i] = literal(argument)
	}
	return fmt.Sprintf(
		"CREATE OR REPLACE TRIGGER %s AFTER %s ON %s FOR EACH ROW EXECUTE FUNCTION %s(%s)",
		triggerName(table), strings.Join(events, " OR "), identifier(table), NotifyFunction, strings.Join(literals, ", "),
	)
}

// triggerArguments are the arguments the trigger hands to the notify function:
// whether the row travels, and the name and schema of the table the trigger is
// attached to, as the catalog has them.
func triggerArguments(withRow bool, name string, schema string) []string {
	if withRow {
		return []string{withRowArgument, name, schema}
	}
	return []string{withoutRowArgument, name, schema}
}

// attachedTable reads name and schema of a table given as an identifier.
const attachedTable = `
	SELECT c.relname, n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE c.oid = to_regclass($1)`

// storedArguments is how Postgres keeps those arguments in pg_trigger.tgargs:
// one after the other, each followed by a zero byte.
func storedArguments(arguments []string) []byte {
	stored := []byte{}
	for _, argument := range arguments {
		stored = append(stored, argument...)
		stored = append(stored, 0)
	}
	return stored
}

// The bits of pg_trigger.tgtype a trigger of this package has: it fires for
// each row, after the statement (no "before" or "instead of" bit), on some of
// the three actions.
const (
	triggerTypeRow    = 1 << 0
	triggerTypeInsert = 1 << 2
	triggerTypeDelete = 1 << 3
	triggerTypeUpdate = 1 << 4
)

func triggerType(actions []Action) int {
	bits := triggerTypeRow
	for _, action := range actions {
		switch action {
		case Insert:
			bits |= triggerTypeInsert
		case Update:
			bits |= triggerTypeUpdate
		case Delete:
			bits |= triggerTypeDelete
		}
	}
	return bits
}

// triggerIsInstalled asks whether table already has exactly the trigger that
// createTrigger would install. Its parameters: the table as an identifier, the
// trigger's name, the notify function, tgtype and tgargs. A trigger somebody
// disabled, restricted to columns or gave a condition does not count.
const triggerIsInstalled = `
	SELECT count(*) FROM pg_trigger t
	WHERE t.tgrelid = to_regclass($1)
	  AND t.tgname = $2::name
	  AND NOT t.tgisinternal
	  AND t.tgfoid = to_regprocedure($3)
	  AND t.tgtype = $4
	  AND t.tgargs = $5
	  AND t.tgenabled = 'O'
	  AND t.tgqual IS NULL
	  AND t.tgattr::text = ''
	  AND t.tgconstraint = 0`

// literal turns a value into a SQL string constant. The E form reads the same
// whatever standard_conforming_strings is set to.
func literal(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `'`, `''`)
	return "E'" + value + "'"
}

// triggerName is the name of the trigger on that table. A trigger lives in the
// schema of its table, so the schema is not part of its name.
func triggerName(table string) string {
	return pgx.Identifier{rawTriggerName(table)}.Sanitize()
}

// rawTriggerName is that name without the quoting, as pg_trigger stores it
// (Postgres cuts it to 63 bytes, as it does with every name).
func rawTriggerName(table string) string {
	_, name := splitQualified(table)
	return identifierName(name) + "_events"
}

var unquotedIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)

// identifier turns a table name into a SQL identifier. Earlier versions put the
// name into the statement unquoted, so it keeps meaning what it meant then:
// a name that is valid unquoted is folded to lower case exactly as Postgres
// folds it, and a name the caller already put in double quotes is taken
// literally. Everything else - spaces, other characters - is quoted as given,
// which also makes reserved words such as "user" usable.
func identifier(table string) string {
	schema, name := splitQualified(table)
	if schema == "" {
		return pgx.Identifier{identifierName(name)}.Sanitize()
	}
	return pgx.Identifier{identifierName(schema), identifierName(name)}.Sanitize()
}

// splitQualified separates a schema-qualified name into its two parts. Only a
// dot outside of quotes separates them, so a quoted name that contains one -
// "reports.2026" - stays a single name.
func splitQualified(table string) (schema string, name string) {
	quoted := false
	for i, r := range table {
		switch {
		case r == '"':
			quoted = !quoted
		case r == '.' && !quoted:
			return table[:i], table[i+1:]
		}
	}
	return "", table
}

func identifierName(table string) string {
	if unquotedIdentifier.MatchString(table) {
		return strings.ToLower(table)
	}
	if len(table) >= 2 && strings.HasPrefix(table, `"`) && strings.HasSuffix(table, `"`) {
		return strings.ReplaceAll(table[1:len(table)-1], `""`, `"`)
	}
	return table
}
