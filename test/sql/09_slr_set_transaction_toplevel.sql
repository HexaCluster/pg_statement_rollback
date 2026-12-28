-- A top level SET TRANSACTION releases the automatic savepoint, the
-- statements that follow it must keep working (this is what pg_dump does)
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

\set VERBOSITY terse

CREATE TABLE tbl_rsl(id integer PRIMARY KEY);
INSERT INTO tbl_rsl VALUES (1);

\echo Test SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 record
SELECT count(*) FROM pg_class WHERE relname = 'tbl_rsl';
SHOW transaction_isolation;
COMMIT;

\echo Test SET TRANSACTION READ ONLY
BEGIN;
SET TRANSACTION READ ONLY;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 record
SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 record
INSERT INTO tbl_rsl VALUES (2); -- Should fail, the transaction is read only
ROLLBACK;

\echo Test that automatic savepoints are back after a read write SET TRANSACTION
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
INSERT INTO tbl_rsl VALUES (3);
INSERT INTO tbl_rsl VALUES (3); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (4);
COMMIT;

SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1, 3 and 4

\echo Test a SET TRANSACTION that fails after a write
BEGIN;
INSERT INTO tbl_rsl VALUES (5);
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; -- Should fail, too late
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SET TRANSACTION SNAPSHOT '00000003-0000001B-1'; -- Should fail, too late
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SET TRANSACTION NOT DEFERRABLE; -- Should fail, too late
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SET TRANSACTION ISOLATION LEVEL READ COMMITTED; -- Should work, same level
INSERT INTO tbl_rsl VALUES (6);
COMMIT;

SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1, 3, 4, 5 and 6

\echo Test a transaction that becomes read only after a write
BEGIN;
INSERT INTO tbl_rsl VALUES (7);
SET TRANSACTION READ ONLY;
SELECT 1/0; -- Should fail
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT * FROM tbl_rsl WHERE id = 7; -- Should show 1 record
INSERT INTO tbl_rsl VALUES (8); -- Should fail, the transaction is read only
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SHOW transaction_read_only; -- Should be on
COMMIT;

SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1, 3, 4, 5, 6 and 7

DROP SCHEMA testrsl CASCADE;
