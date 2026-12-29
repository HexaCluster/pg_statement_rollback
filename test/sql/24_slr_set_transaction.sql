\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);

-- The transaction must survive to a SET TRANSACTION that fails
BEGIN;
INSERT INTO slr_t VALUES (1);
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET TRANSACTION SNAPSHOT '00000003-0000001B-1'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET TRANSACTION NOT DEFERRABLE; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET transaction_isolation TO 'repeatable read'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET transaction_isolation TO 'wrong'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET transaction_read_only TO 'wrong'; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SET TRANSACTION ISOLATION LEVEL READ COMMITTED; -- same level
SET TRANSACTION READ WRITE;
INSERT INTO slr_t VALUES (2);
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2

-- Before any query but in a savepoint of the client, where it can't work
BEGIN;
SAVEPOINT s1;
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
ROLLBACK TO s1;
COMMIT;
BEGIN;
-- And this one must still work
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ WRITE, DEFERRABLE;
SHOW transaction_isolation;
SHOW transaction_deferrable;
INSERT INTO slr_t VALUES (3);
INSERT INTO slr_t VALUES (3); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2 and 3
DROP TABLE slr_t;
