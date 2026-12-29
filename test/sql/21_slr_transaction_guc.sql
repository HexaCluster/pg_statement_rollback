\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);
-- Transaction characteristics set through their GUC
BEGIN;
SET transaction_isolation TO 'serializable';
SET transaction_deferrable TO on;
SHOW transaction_isolation;
INSERT INTO slr_t VALUES (2);
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2
ROLLBACK;
-- READ ONLY must apply to the whole transaction
BEGIN;
INSERT INTO slr_t VALUES (2);
SET transaction_read_only TO on;
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2
RELEASE "PgSLRAutoSvpt"; -- there is one because of the INSERT
INSERT INTO slr_t VALUES (3); -- will fail, must still be READ ONLY
ROLLBACK;
BEGIN;
SET transaction_read_only TO on;
INSERT INTO slr_t VALUES (3); -- will fail
ROLLBACK TO "PgSLRAutoSvpt"; -- will fail
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1
DROP TABLE slr_t;
