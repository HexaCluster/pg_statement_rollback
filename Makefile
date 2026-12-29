LIB = pg_statement_rollback

PGFILEDESC = "pg_statement_rollback - Automatic rollback at statement level for PostgreSQL"

PG_CONFIG = pg_config

DOCS = $(wildcard README*)
MODULES = pg_statement_rollback

TESTS        = 01_slr_basic  \
	       02_slr_release \
	       03_slr_cursor \
	       04_slr_log_writeonly \
	       05_slr_write_cte \
	       06_slr_do_block \
	       07_slr_set_transaction \
	       08_slr_planner_error \
	       09_slr_set_transaction_toplevel \
	       10_slr_rollback_to_savepoint \
	       11_slr_saved_resowner \
	       12_slr_chain \
	       13_slr_partition \
	       14_slr_release_auto \
	       15_slr_sql_function \
	       16_slr_function_ddl \
	       17_slr_rule \
	       18_slr_xact_state \
	       19_slr_savepoint_stack \
	       20_slr_chain_multi \
	       21_slr_transaction_guc \
	       22_slr_function_level \
	       23_slr_error_not_logged \
	       24_slr_set_transaction \
	       25_slr_becomes_readonly \
	       26_slr_c_function

REGRESS      = $(patsubst test/sql/%.sql,%,$(TESTS))
REGRESS_OPTS = --inputdir=test

PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

