\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);

-- A BEGIN that fails must not be seen as an open transaction
INSERT INTO slr_t SELECT 9 WHERE false\; BEGIN ISOLATION LEVEL SERIALIZABLE; -- will fail
INSERT INTO slr_t VALUES (2);
BEGIN;
SELECT 1/0; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2
COMMIT;

-- The transaction is still open after the failure of these commands
BEGIN;
COMMIT PREPARED 'slr'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (3);
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
ROLLBACK PREPARED 'slr'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (4);
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2, 3 and 4
ROLLBACK;
DROP TABLE slr_t;
