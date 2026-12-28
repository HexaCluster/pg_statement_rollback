-- What a utility command run by a function has done must be kept when a
-- later statement fails and is rolled back
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_rsl(id integer PRIMARY KEY, val varchar(256));
INSERT INTO tbl_rsl VALUES (1, 'one');
CREATE TABLE tbl_plain(id integer);

CREATE FUNCTION create_table() RETURNS void AS $$
BEGIN
    CREATE TABLE tbl_made(id integer);
END
$$ LANGUAGE plpgsql;

CREATE FUNCTION truncate_table() RETURNS void AS $$
BEGIN
    TRUNCATE tbl_plain;
END
$$ LANGUAGE plpgsql;

CREATE FUNCTION create_table_sql() RETURNS void AS $$
    CREATE TABLE tbl_made_sql(id integer);
$$ LANGUAGE sql;

CREATE FUNCTION create_and_fail() RETURNS void AS $$
BEGIN
    CREATE TABLE tbl_not_made(id integer);
    INSERT INTO tbl_rsl VALUES (1, 'one');
END
$$ LANGUAGE plpgsql;

\set VERBOSITY terse

\echo Test CREATE TABLE in a PL/pgSQL function
BEGIN;
SELECT create_table();
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_made; -- Should work, the table exists
COMMIT;

\echo Test TRUNCATE in a PL/pgSQL function
INSERT INTO tbl_plain VALUES (1);
BEGIN;
SELECT truncate_table();
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_plain; -- Should show 0
COMMIT;

\echo Test CREATE TABLE in an SQL function
BEGIN;
SELECT create_table_sql();
INSERT INTO tbl_rsl VALUES (1, 'one'); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_made_sql; -- Should work, the table exists
COMMIT;

\echo Test a function that fails after a utility command
BEGIN;
INSERT INTO tbl_rsl VALUES (2, 'two');
SELECT create_and_fail(); -- Should fail with a duplicate key
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
SELECT count(*) FROM tbl_not_made; -- Should fail, the table does not exist
ROLLBACK TO SAVEPOINT "PgSLRAutoSvpt";
INSERT INTO tbl_rsl VALUES (3, 'three');
COMMIT;
SELECT * FROM tbl_rsl ORDER BY id; -- Should show records 1, 2 and 3

DROP SCHEMA testrsl CASCADE;
