-- A SELECT on a partitioned table or on an inheritance parent is not a write,
-- no automatic savepoint must be created for it
LOAD 'pg_statement_rollback.so';
SET pg_statement_rollback.enabled TO on;
SET pg_statement_rollback.savepoint_name TO 'aze';
SET pg_statement_rollback.enable_writeonly TO on;

DROP SCHEMA IF EXISTS testrsl CASCADE;
CREATE SCHEMA testrsl;

SET search_path TO testrsl,public;

CREATE TABLE tbl_part(id integer, val varchar(256)) PARTITION BY RANGE (id);
CREATE TABLE tbl_part_1 PARTITION OF tbl_part FOR VALUES FROM (0) TO (100);
CREATE TABLE tbl_part_2 PARTITION OF tbl_part FOR VALUES FROM (100) TO (200);
CREATE TABLE tbl_parent(id integer, val varchar(256));
CREATE TABLE tbl_child() INHERITS (tbl_parent);
CREATE VIEW view_part AS SELECT * FROM tbl_part;

SET log_min_duration_statement TO -1;
SET log_statement TO 'all';
SET log_duration TO off;
SET client_min_messages TO LOG;

\echo Test that reading does not create a savepoint
BEGIN;
SELECT count(*) FROM tbl_part;
SELECT count(*) FROM tbl_parent;
SELECT count(*) FROM view_part;
SELECT count(*) FROM tbl_part p JOIN tbl_parent i ON (p.id = i.id);

\echo Test that writing creates a savepoint
INSERT INTO tbl_part VALUES (1, 'one'), (101, 'one hundred and one');
UPDATE tbl_part SET val = 'updated' WHERE id = 101;
INSERT INTO tbl_parent VALUES (1, 'one');
INSERT INTO tbl_child VALUES (2, 'two');
UPDATE tbl_parent SET val = 'updated';
SELECT id FROM tbl_part ORDER BY id FOR UPDATE;
DELETE FROM tbl_part WHERE id = 1;
INSERT INTO tbl_part VALUES (300, 'no partition'); -- Should fail, no partition
ROLLBACK TO SAVEPOINT aze;
SELECT * FROM tbl_part ORDER BY id; -- Should show record 101
COMMIT;

SET client_min_messages TO NOTICE;
DROP SCHEMA testrsl CASCADE;
