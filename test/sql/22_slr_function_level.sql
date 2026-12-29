\set VERBOSITY terse
\set ECHO all
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled = 1;
-- Function executed when the executor starts, by the pruning of partitions
CREATE TABLE slr_t(id integer PRIMARY KEY);
INSERT INTO slr_t VALUES (1);
CREATE TABLE slr_p(id integer) PARTITION BY RANGE (id);
CREATE TABLE slr_p1 PARTITION OF slr_p FOR VALUES FROM (0) TO (10);
CREATE TABLE slr_p2 PARTITION OF slr_p FOR VALUES FROM (10) TO (20);
INSERT INTO slr_p VALUES (1), (11);
CREATE FUNCTION slr_stable() RETURNS integer AS $$
DECLARE
    r integer;
BEGIN
    SELECT id INTO r FROM slr_t WHERE id = 1;
    RETURN r;
END;
$$ LANGUAGE plpgsql STABLE;
SET pg_statement_rollback.enable_writeonly TO off;
BEGIN;
SELECT id FROM slr_p WHERE id = slr_stable();
INSERT INTO slr_t VALUES (2);
INSERT INTO slr_t VALUES (1); -- will fail
ROLLBACK TO "PgSLRAutoSvpt";
SELECT id FROM slr_t ORDER BY id; -- must return 1 and 2
ROLLBACK;
RESET pg_statement_rollback.enable_writeonly;
DROP FUNCTION slr_stable();
DROP TABLE slr_t;
DROP TABLE slr_p;
