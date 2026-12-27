-- A transaction started by COMMIT AND CHAIN or ROLLBACK AND CHAIN has its
-- automatic savepoints like one opened with BEGIN
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));

\echo Test COMMIT AND CHAIN
BEGIN;
INSERT INTO tbl_rsl VALUES (1, 'one');
COMMIT AND CHAIN;
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (2, 'two');
INSERT INTO tbl_rsl VALUES (2, 'two'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2

\echo Test ROLLBACK AND CHAIN
BEGIN;
INSERT INTO tbl_rsl VALUES (3, 'three');
ROLLBACK AND CHAIN;
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (4, 'four');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2 and 4

\echo Test COMMIT AND CHAIN after an error and several chains
BEGIN;
INSERT INTO tbl_rsl VALUES (5, 'five');
INSERT INTO tbl_rsl VALUES (5, 'five'); -- Should fail with a duplicate key
COMMIT AND CHAIN; -- The transaction is rolled back, a new one starts
INSERT INTO tbl_rsl VALUES (6, 'six');
COMMIT AND CHAIN;
INSERT INTO tbl_rsl VALUES (7, 'seven');
INSERT INTO tbl_rsl VALUES (7, 'seven'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT AND CHAIN;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2, 4, 6 and 7
ROLLBACK;

\echo Test that a read only transaction stays without savepoint
BEGIN READ ONLY;
SELECT count(*) FROM tbl_rsl;
COMMIT AND CHAIN;
SHOW transaction_read_only;
SELECT count(*) FROM tbl_rsl;
COMMIT;

\echo Test COMMIT AND CHAIN with a deferred constraint
CREATE TABLE tbl_ref(id integer PRIMARY KEY, ref integer REFERENCES tbl_rsl(id) DEFERRABLE INITIALLY DEFERRED);
BEGIN;
INSERT INTO tbl_ref VALUES (1, 1);
COMMIT AND CHAIN; -- The constraint is checked by the commit
INSERT INTO tbl_ref VALUES (1, 1); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_ref VALUES (2, 999);
COMMIT AND CHAIN; -- Should fail on the foreign key, no transaction is started
INSERT INTO tbl_ref VALUES (3, 2);
SELECT * FROM tbl_ref ORDER BY id; -- Should show records 1 and 3

DROP SCHEMA testrsl CASCADE;
