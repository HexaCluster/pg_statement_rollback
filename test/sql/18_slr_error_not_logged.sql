-- A failed statement must be handled the same way when the error is not
-- written to the server log
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

\set VERBOSITY terse

CREATE TABLE tbl_rsl(id integer PRIMARY KEY);

CREATE FUNCTION write_and_fail() RETURNS integer AS $$
BEGIN
    INSERT INTO tbl_rsl VALUES (50);
    INSERT INTO tbl_rsl VALUES (50);
    RETURN 1;
END
$$ LANGUAGE plpgsql;

CREATE FUNCTION write_and_catch() RETURNS integer AS $$
BEGIN
    INSERT INTO tbl_rsl VALUES (60);
    BEGIN
        INSERT INTO tbl_rsl VALUES (60);
    EXCEPTION WHEN unique_violation THEN
        NULL;
    END;
    RETURN 1;
END
$$ LANGUAGE plpgsql;

SET log_min_messages TO fatal;

\echo Test a function that fails after a write
BEGIN;
INSERT INTO tbl_rsl VALUES (1);
SELECT write_and_fail(); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (2);
INSERT INTO tbl_rsl VALUES (2); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test a DO block that fails after a write
BEGIN;
INSERT INTO tbl_rsl VALUES (3);
DO $$ BEGIN INSERT INTO tbl_rsl VALUES (4); INSERT INTO tbl_rsl VALUES (4); END $$; -- Should fail
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (5);
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2, 3 and 5

\echo Test a function that catches its own error
BEGIN;
SELECT write_and_catch();
INSERT INTO tbl_rsl VALUES (60); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2, 3, 5 and 60

RESET log_min_messages;

DROP SCHEMA testrsl CASCADE;
