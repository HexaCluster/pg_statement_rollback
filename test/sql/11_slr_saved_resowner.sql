-- The savepoint created at the end of a query uses what was saved at the
-- start of the same query, there is no savepoint when nothing was saved
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));
INSERT INTO tbl_rsl VALUES (1, 'one');

\echo Test the extension enabled by a query that locks rows
BEGIN;
SET pg_statement_rollback.enabled TO off;
SELECT set_config('pg_statement_rollback.enabled', 'on', false) FROM tbl_rsl WHERE id = 1 FOR UPDATE;
INSERT INTO tbl_rsl VALUES (2, 'two');
INSERT INTO tbl_rsl VALUES (2, 'two'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test the same with all the statements handled
SET pg_statement_rollback.enable_writeonly TO off;
BEGIN;
SET pg_statement_rollback.enabled TO off;
SELECT set_config('pg_statement_rollback.enabled', 'on', false);
INSERT INTO tbl_rsl VALUES (3, 'three');
SELECT 1/0; -- Should fail with a division by zero
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2 and 3

DROP SCHEMA testrsl CASCADE;
