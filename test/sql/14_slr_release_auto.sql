-- The client can release the automatic savepoint, the next statements must
-- keep working and get a new one
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));

\echo Test RELEASE of the automatic savepoint by the client
BEGIN;
INSERT INTO tbl_rsl VALUES (1, 'one');
RELEASE SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (2, 'two'); -- Should work
INSERT INTO tbl_rsl VALUES (2, 'two'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test RELEASE right after BEGIN and twice in a row
BEGIN;
RELEASE SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (3, 'three');
RELEASE SAVEPOINT "PgSLRAutoSvpt";
RELEASE SAVEPOINT "PgSLRAutoSvpt"; -- Should fail, there is none left
ROLLBACK;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test RELEASE of the automatic savepoint above a client savepoint
BEGIN;
INSERT INTO tbl_rsl VALUES (4, 'four');
SAVEPOINT s1;
INSERT INTO tbl_rsl VALUES (5, 'five');
RELEASE SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (6, 'six');
INSERT INTO tbl_rsl VALUES (6, 'six'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
ROLLBACK TO SAVEPOINT s1; -- Should work, s1 still exists
INSERT INTO tbl_rsl VALUES (7, 'seven');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2, 4 and 7

\echo Test with another savepoint name
SET pg_statement_rollback.savepoint_name TO 'aze';
BEGIN;
INSERT INTO tbl_rsl VALUES (8, 'eight');
RELEASE aze;
INSERT INTO tbl_rsl VALUES (9, 'nine');
INSERT INTO tbl_rsl VALUES (9, 'nine'); -- Should fail with a duplicate key
ROLLBACK TO aze;
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2, 4, 7, 8 and 9

DROP SCHEMA testrsl CASCADE;
