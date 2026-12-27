-- A statement rewritten by a rule into several queries must be rolled back
-- as a whole when one of the queries fails
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY);
CREATE TABLE tbl_log(id integer CHECK (id < 100));
CREATE RULE rule_log AS ON INSERT TO tbl_rsl
    DO ALSO INSERT INTO tbl_log VALUES (new.id);

CREATE TABLE tbl_three(id integer PRIMARY KEY);
CREATE TABLE tbl_log2(id integer CHECK (id < 100));
CREATE RULE rule_three_1 AS ON INSERT TO tbl_three
    DO ALSO INSERT INTO tbl_log VALUES (0 - new.id);
CREATE RULE rule_three_2 AS ON INSERT TO tbl_three
    DO ALSO INSERT INTO tbl_log2 VALUES (new.id);

CREATE TABLE tbl_notify(id integer PRIMARY KEY);
CREATE RULE rule_notify AS ON INSERT TO tbl_notify DO ALSO NOTIFY rsl;
CREATE TABLE tbl_instead(id integer);
CREATE RULE rule_instead AS ON INSERT TO tbl_instead DO INSTEAD (
    INSERT INTO tbl_notify VALUES (new.id);
    INSERT INTO tbl_log2 VALUES (new.id));

\set VERBOSITY terse

\echo Test a statement whose second query fails
BEGIN;
INSERT INTO tbl_rsl VALUES (1);
INSERT INTO tbl_rsl VALUES (500); -- Should fail on the check constraint
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT * FROM tbl_rsl ORDER BY id; -- Should show record 1 only
SELECT * FROM tbl_log ORDER BY id; -- Should show record 1 only
INSERT INTO tbl_rsl VALUES (2);
INSERT INTO tbl_rsl VALUES (2); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1 and 2
SELECT * FROM tbl_log ORDER BY id; -- Should show records 1 and 2

\echo Test a statement whose third query fails
BEGIN;
INSERT INTO tbl_three VALUES (10);
INSERT INTO tbl_three VALUES (200); -- Should fail on the check of tbl_log2
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_three VALUES (20) RETURNING id;
COMMIT;
SELECT * FROM tbl_three ORDER BY id; -- Should show records 10 and 20
SELECT * FROM tbl_log ORDER BY id; -- Should show records -20, -10, 1 and 2
SELECT * FROM tbl_log2 ORDER BY id; -- Should show records 10 and 20

\echo Test a statement with a NOTIFY between two queries
BEGIN;
INSERT INTO tbl_instead VALUES (30);
INSERT INTO tbl_instead VALUES (300); -- Should fail on the check of tbl_log2
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_notify VALUES (31);
INSERT INTO tbl_notify VALUES (31); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
COMMIT;
SELECT * FROM tbl_notify ORDER BY id; -- Should show records 30 and 31
SELECT * FROM tbl_log2 ORDER BY id; -- Should show records 10, 20 and 30

DROP SCHEMA testrsl CASCADE;
