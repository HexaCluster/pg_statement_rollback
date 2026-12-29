\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
CREATE TABLE slr_t(id integer PRIMARY KEY);
CREATE FUNCTION slr_write_fail() RETURNS void AS $$
BEGIN
    INSERT INTO slr_t VALUES (50);
    INSERT INTO slr_t VALUES (50);
END;
$$ LANGUAGE plpgsql;
CREATE FUNCTION slr_write_catch() RETURNS void AS $$
BEGIN
    INSERT INTO slr_t VALUES (60);
    BEGIN
        INSERT INTO slr_t VALUES (60);
    EXCEPTION WHEN unique_violation THEN
        NULL;
    END;
END;
$$ LANGUAGE plpgsql;

-- Errors are not sent to the server log
SET log_min_messages TO fatal;
BEGIN;
INSERT INTO slr_t VALUES (1);
SELECT slr_write_fail(); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (2);
DO $$ BEGIN INSERT INTO slr_t VALUES (3); INSERT INTO slr_t VALUES (3); END; $$; -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
INSERT INTO slr_t VALUES (4);
INSERT INTO slr_t VALUES (4); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2 and 4

-- The write done before a caught exception must be preserved
BEGIN;
SELECT slr_write_catch();
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
COMMIT;
SELECT id FROM slr_t ORDER BY id; -- must return 1, 2, 4 and 60
RESET log_min_messages;
DROP FUNCTION slr_write_fail();
DROP FUNCTION slr_write_catch();
DROP TABLE slr_t;
