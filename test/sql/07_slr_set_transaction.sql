-- SET TRANSACTION run from a DO block or a function must not release the
-- automatic savepoint of the calling statement
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

-- The CONTEXT line of the errors below differs between major versions
\set VERBOSITY terse

CREATE TABLE tbl_rsl(id integer PRIMARY KEY);

CREATE FUNCTION set_iso() RETURNS void AS $$
BEGIN
    SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
END
$$ LANGUAGE plpgsql;

\echo Test SET TRANSACTION READ ONLY in a DO block
BEGIN;
INSERT INTO tbl_rsl VALUES (1);
DO $$
BEGIN
    SET TRANSACTION READ ONLY;
END $$;
SHOW transaction_read_only;
INSERT INTO tbl_rsl VALUES (2); -- Should fail, the transaction is read only
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 record
COMMIT;

\echo Test SET TRANSACTION ISOLATION LEVEL in a function
BEGIN;
INSERT INTO tbl_rsl VALUES (3);
SELECT set_iso(); -- Should fail with a regular error
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (4);
COMMIT;

\echo Test SET TRANSACTION ISOLATION LEVEL with EXECUTE in a DO block
BEGIN;
INSERT INTO tbl_rsl VALUES (5);
DO $$
BEGIN
    EXECUTE 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ';
END $$; -- Should fail with a regular error
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (6);
COMMIT;

SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1, 3, 4, 5 and 6

\echo Test a write followed by SET TRANSACTION READ ONLY in a DO block
BEGIN;
DO $$
BEGIN
    INSERT INTO tbl_rsl VALUES (7);
    SET TRANSACTION READ ONLY;
END $$;
SHOW transaction_read_only; -- Should show on
INSERT INTO tbl_rsl VALUES (8); -- Should fail, the transaction is read only
ROLLBACK;

DROP SCHEMA testrsl CASCADE;
