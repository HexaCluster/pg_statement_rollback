\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);
-- Statements sent in the same query string than the AND CHAIN
BEGIN\; INSERT INTO slr_t VALUES (2)\; COMMIT AND CHAIN\; INSERT INTO slr_t VALUES (3)\; INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2 and 3
ROLLBACK AND CHAIN\; INSERT INTO slr_t VALUES (4)\; INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2 and 4
COMMIT AND CHAIN\; COMMIT;
INSERT INTO slr_t VALUES (5);
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2, 4 and 5
DROP TABLE slr_t;
