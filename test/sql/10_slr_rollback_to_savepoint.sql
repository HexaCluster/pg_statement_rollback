-- ROLLBACK TO a savepoint of the client must leave this savepoint usable
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));

\echo Test a write after ROLLBACK TO a client savepoint
BEGIN;
INSERT INTO tbl_rsl VALUES (1, 'one');
SAVEPOINT s1;
INSERT INTO tbl_rsl VALUES (2, 'two');
ROLLBACK TO SAVEPOINT s1;
INSERT INTO tbl_rsl VALUES (3, 'three');
ROLLBACK TO SAVEPOINT s1; -- Should work, s1 still exists
SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 record
INSERT INTO tbl_rsl VALUES (4, 'four');
RELEASE SAVEPOINT s1;
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 4

\echo Test statement rollback after ROLLBACK TO a client savepoint
BEGIN;
SAVEPOINT s1;
INSERT INTO tbl_rsl VALUES (5, 'five');
INSERT INTO tbl_rsl VALUES (5, 'five'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT s1; -- The client rolls back to its own savepoint
INSERT INTO tbl_rsl VALUES (6, 'six');
INSERT INTO tbl_rsl VALUES (6, 'six'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (7, 'seven');
ROLLBACK TO SAVEPOINT s1; -- Should work, s1 still exists
INSERT INTO tbl_rsl VALUES (8, 'eight');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 4 and 8

\echo Test nested client savepoints
BEGIN;
SAVEPOINT s1;
INSERT INTO tbl_rsl VALUES (9, 'nine');
SAVEPOINT s2;
INSERT INTO tbl_rsl VALUES (10, 'ten');
ROLLBACK TO SAVEPOINT s2;
INSERT INTO tbl_rsl VALUES (11, 'eleven');
ROLLBACK TO SAVEPOINT s2; -- Should work, s2 still exists
INSERT INTO tbl_rsl VALUES (12, 'twelve');
ROLLBACK TO SAVEPOINT s1; -- Should work, s1 still exists
INSERT INTO tbl_rsl VALUES (13, 'thirteen');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 4, 8 and 13

DROP SCHEMA testrsl CASCADE;
