\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);

-- Function written in C that writes directly
BEGIN;
SELECT lo_from_bytea(424242, 'slr');
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT lo_get(424242); -- must exist
SELECT lo_put(424242, 3, 'ok');
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT convert_from(lo_get(424242), 'UTF8'); -- must return slrok
ROLLBACK;

-- Function call messages of the protocol, used by lo_import of libpq
BEGIN;
\lo_import /dev/null
\set loid :LASTOID
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT count(*) FROM pg_largeobject_metadata WHERE oid = :loid; -- must return 1
\lo_unlink :loid
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT count(*) FROM pg_largeobject_metadata WHERE oid = :loid; -- must return 0
ROLLBACK;

-- No savepoint after a C function that doesn't write
SET log_min_duration_statement TO -1;
SET log_duration TO off;
SET log_statement TO 'all';
SET client_min_messages TO LOG;
BEGIN;
SELECT lower('A');
SELECT lo_from_bytea(424242, 'slr');
SELECT lower('A');
ROLLBACK;
RESET client_min_messages;
RESET log_statement;
DROP TABLE slr_t;
