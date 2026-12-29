\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);

-- The writes done before READ ONLY must be preserved
BEGIN;
INSERT INTO slr_t VALUES (1);
SET TRANSACTION READ ONLY;
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (2); -- will fail, still READ ONLY
ROLLBACK TO "PgSLRAutoSvpt";
SAVEPOINT s1;
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
ROLLBACK TO s1;
RELEASE s1;
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SHOW transaction_read_only;
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1

-- Same thing when this is done by a function
CREATE FUNCTION slr_readonly(i integer) RETURNS void AS $$
BEGIN
    INSERT INTO slr_t VALUES (i);
    SET TRANSACTION READ ONLY;
END;
$$ LANGUAGE plpgsql;
BEGIN;
SELECT slr_readonly(2);
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (3); -- will fail, still READ ONLY
ROLLBACK TO "PgSLRAutoSvpt";
SHOW transaction_read_only;
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2

-- No savepoint when nothing has been written before
SET log_min_duration_statement TO -1;
SET log_duration TO off;
SET log_statement TO 'all';
SET client_min_messages TO LOG;
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT id FROM slr_t ORDER BY id;
COMMIT;
-- And a last one when it becomes READ ONLY after a write
BEGIN;
INSERT INTO slr_t VALUES (3);
SET TRANSACTION READ ONLY;
SELECT id FROM slr_t ORDER BY id;
ROLLBACK;
RESET client_min_messages;
RESET log_statement;
DROP FUNCTION slr_readonly(integer);
DROP TABLE slr_t;
