\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);

-- Changes done before the RELEASE of a client savepoint must be preserved
BEGIN;
INSERT INTO slr_t VALUES (120);
SAVEPOINT s1;
INSERT INTO slr_t VALUES (121);
SAVEPOINT s2;
INSERT INTO slr_t VALUES (122);
RELEASE s1;
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1, 120, 121 and 122
ROLLBACK;

-- Same with the automatic savepoint above a client savepoint
BEGIN;
SAVEPOINT s1;
INSERT INTO slr_t VALUES (130);
RELEASE "PgSLRAutoSvpt";
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 130
ROLLBACK TO s1;
SELECT id FROM slr_t ORDER BY id; -- must return 1
ROLLBACK;

-- First statement failing after a ROLLBACK TO a client savepoint
BEGIN;
INSERT INTO slr_t VALUES (110);
SAVEPOINT s1;
INSERT INTO slr_t VALUES (111);
ROLLBACK TO s1;
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
ROLLBACK TO s1;
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 110
ROLLBACK;

-- Savepoints of the client changed while the extension is disabled
BEGIN;
INSERT INTO slr_t VALUES (160);
SET pg_statement_rollback.enabled TO off;
SAVEPOINT s1;
INSERT INTO slr_t VALUES (161);
SET pg_statement_rollback.enabled TO on;
INSERT INTO slr_t VALUES (162);
ROLLBACK TO s1;
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 160
ROLLBACK;

-- The number of open savepoints must not grow
SET log_min_duration_statement TO -1;
SET log_duration TO off;
SET log_statement TO 'all';
SET client_min_messages TO LOG;
BEGIN;
SAVEPOINT s1;
ROLLBACK TO s1;
RELEASE s1;
INSERT INTO slr_t VALUES (170);
ROLLBACK;
RESET client_min_messages;
RESET log_statement;
DROP TABLE slr_t;
