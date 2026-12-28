-- A statement that fails in the planner must not stop the automatic
-- savepoints for the statements that follow
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY);

\echo Test write statements after a planner error
BEGIN;
SELECT 1/0; -- Fails when the planner folds the constant expression
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (1);
INSERT INTO tbl_rsl VALUES (2);
INSERT INTO tbl_rsl VALUES (1); -- Should fail
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_rsl; -- Should show 2
COMMIT;

\echo Test the next transaction of the session
BEGIN;
INSERT INTO tbl_rsl VALUES (3);
INSERT INTO tbl_rsl VALUES (1); -- Should fail
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_rsl; -- Should show 3
COMMIT;

\echo Test EXECUTE of a prepared statement after a planner error
SET plan_cache_mode TO force_generic_plan;
PREPARE ins(integer) AS INSERT INTO tbl_rsl VALUES ($1);
BEGIN;
EXECUTE ins(4);
SELECT 1/0;
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
EXECUTE ins(5);
EXECUTE ins(5); -- Should fail
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_rsl; -- Should show 5
COMMIT;
DEALLOCATE ins;

SELECT * FROM tbl_rsl ORDER BY id; -- Should show 1 to 5

DROP SCHEMA testrsl CASCADE;
