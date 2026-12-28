-- A utility command run by an SQL function must not release or create the
-- automatic savepoint in the middle of the calling statement
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));

CREATE FUNCTION write_and_set() RETURNS void AS $$
    INSERT INTO tbl_rsl VALUES (1, 'one');
    SET LOCAL work_mem = '2MB';
$$ LANGUAGE sql;

CREATE FUNCTION declare_cursor() RETURNS void AS $$
    DECLARE c CURSOR FOR SELECT 1
$$ LANGUAGE sql;

CREATE FUNCTION set_and_fail() RETURNS void AS $$
    INSERT INTO tbl_rsl VALUES (3, 'three');
    SET LOCAL work_mem = '2MB';
    INSERT INTO tbl_rsl VALUES (3, 'three');
$$ LANGUAGE sql;

\echo Test an SQL function that writes and runs a utility command
BEGIN;
SELECT write_and_set();
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (2, 'two');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test an SQL function that declares a cursor
BEGIN;
SELECT declare_cursor();
FETCH ALL FROM c;
CLOSE c;
INSERT INTO tbl_rsl VALUES (2, 'two'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;

\echo Test an SQL function that fails after a utility command
\set VERBOSITY terse
BEGIN;
SELECT set_and_fail(); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2
COMMIT;

DROP SCHEMA testrsl CASCADE;
