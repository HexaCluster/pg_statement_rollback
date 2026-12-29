/*-------------------------------------------------------------------------
 *
 * pg_statement_rollback.c
 *
 *    Add support to Oracle/DB2 style rollback at statement level in PostgreSQL.
 *
 * Authors: Julien Rouhaud, Dave Sharpe, Gilles Darold 
 * Licence: PostgreSQL
 * Copyright (c) 2020-2024 LzLabs, GmbH
 *
 * How it works
 * ------------
 *
 * An automatic savepoint is created at the beginning of a transaction block and
 * replaced (RELEASE + SAVEPOINT) after each statement of the client that has
 * something to preserve. After an error the client just has to ROLLBACK TO it.
 *
 * The savepoint can only be replaced between two statements of the client. This
 * is done at two different places:
 *
 * - by slr_ProcessUtility() and slr_ExecutorEnd() at the end of a statement
 *   executed in the unnamed portal. This is always the case with the simple
 *   query protocol, where a message can contain several statements.
 * - by slr_message_end(), before the next message of the client is read, for all
 *   that could not be done by the hooks: see slr_request_savepoint().
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/transam.h"
#include "access/xact.h"
#include "catalog/objectaccess.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/pg_list.h"
#include "optimizer/planner.h"
#if PG_VERSION_NUM >= 160000
#include "parser/parse_relation.h"
#endif
#include "tcop/pquery.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"

#if PG_VERSION_NUM < 90500
#error Minimum version of PostgreSQL required is 9.5
#endif

/* Define the hooks proto/parameters following the PostgreSQL version */
#if PG_VERSION_NUM >= 140000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
					bool readOnlyTree, \
					ProcessUtilityContext context, ParamListInfo params, \
					QueryEnvironment *queryEnv, DestReceiver *dest, \
					QueryCompletion *qc
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc
#elif PG_VERSION_NUM >= 130000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
					ProcessUtilityContext context, ParamListInfo params, \
					QueryEnvironment *queryEnv, DestReceiver *dest, \
					QueryCompletion *qc
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, context, params, queryEnv, dest, qc
#elif PG_VERSION_NUM >= 100000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
					ProcessUtilityContext context, ParamListInfo params, \
					QueryEnvironment *queryEnv, DestReceiver *dest, \
					char *completionTag
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, context, params, queryEnv, dest, completionTag
#else
#define SLR_PROCESSUTILITY_PROTO Node *parsetree, const char *queryString, \
					ProcessUtilityContext context, ParamListInfo params, \
					DestReceiver *dest, char *completionTag
#define SLR_PROCESSUTILITY_ARGS parsetree, queryString, context, params, dest, completionTag
#endif

#if PG_VERSION_NUM >= 190000
#define SLR_PLANNERHOOK_PROTO Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams, ExplainState *es
#define SLR_PLANNERHOOK_ARGS parse, query_string, cursorOptions, boundParams, es
#elif PG_VERSION_NUM >= 130000
#define SLR_PLANNERHOOK_PROTO Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams
#define SLR_PLANNERHOOK_ARGS parse, query_string, cursorOptions, boundParams
#else
#define SLR_PLANNERHOOK_PROTO Query *parse, int cursorOptions, ParamListInfo boundParams
#define SLR_PLANNERHOOK_ARGS parse, cursorOptions, boundParams
#endif

#if PG_VERSION_NUM >= 180000
#define SLR_EXECUTORRUN_PROTO QueryDesc *queryDesc, ScanDirection direction, uint64 count
#define SLR_EXECUTORRUN_ARGS queryDesc, direction, count
#elif PG_VERSION_NUM >= 100000
#define SLR_EXECUTORRUN_PROTO QueryDesc *queryDesc, ScanDirection direction, uint64 count, bool execute_once
#define SLR_EXECUTORRUN_ARGS queryDesc, direction, count, execute_once
#elif PG_VERSION_NUM >= 90600
#define SLR_EXECUTORRUN_PROTO QueryDesc *queryDesc, ScanDirection direction, uint64 count
#define SLR_EXECUTORRUN_ARGS queryDesc, direction, count
#else
#define SLR_EXECUTORRUN_PROTO QueryDesc *queryDesc, ScanDirection direction, long count
#define SLR_EXECUTORRUN_ARGS queryDesc, direction, count
#endif

PG_MODULE_MAGIC;

/*
 * Run some code of PostgreSQL that can execute functions. The statements that
 * they execute are seen by the hooks with slr_nest_level > 0, they are not sent
 * by the client and the savepoint must not be touched at that time.
 */
#define SLR_NESTED(code) \
	do { \
		slr_nest_level++; \
		PG_TRY(); \
		{ \
			code; \
		} \
		PG_CATCH(); \
		{ \
			slr_nest_level--; \
			PG_RE_THROW(); \
		} \
		PG_END_TRY(); \
		slr_nest_level--; \
	} while (0)

void		_PG_init(void);
void		_PG_fini(void);

/* Variables to saved hook values in case of unload */
static planner_hook_type prev_planner_hook = NULL;
static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ExecutorRun_hook_type prev_ExecutorRun = NULL;
static ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static ExecutorFinish_hook_type prev_ExecutorFinish = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;
static object_access_hook_type prev_object_access = NULL;

/* Functions used with hooks */
static PlannedStmt *slr_planner(SLR_PLANNERHOOK_PROTO);
static void slr_ProcessUtility(SLR_PROCESSUTILITY_PROTO);
static void slr_ExecutorStart(QueryDesc *queryDesc, int eflags);
static void slr_ExecutorRun(SLR_EXECUTORRUN_PROTO);
static void slr_ExecutorFinish(QueryDesc *queryDesc);
static void slr_ExecutorEnd(QueryDesc *queryDesc);
static void slr_object_access(ObjectAccessType access, Oid classId,
							  Oid objectId, int subId, void *arg);
static void slr_xact_callback(XactEvent event, void *arg);

/* What must be done */
static bool slr_transaction_stmt(TransactionStmt *stmt);
static bool slr_set_requires_release(VariableSetStmt *stmt);
static bool slr_is_write_query(QueryDesc *queryDesc);
static bool slr_is_unnamed_portal(void);
static bool slr_has_more_queries(void *stmt);
static bool slr_has_written(void);
static void slr_check_chain(void);

/* Handling of the savepoint */
static bool slr_savepoint_allowed(void);
static void slr_request_savepoint(void);
static void slr_replace_savepoint(MemoryContext portalContext,
								  bool xact_command, bool create);
static void slr_define_savepoint(void);
static void slr_release_savepoint(void);
static void slr_restore_resowner(void *arg);
static void slr_register_message_end(void);
static void slr_message_end(void *arg);
static void slr_log(const char *kind);

/* Stack of the automatic savepoints */
static void slr_push_level(int level);
static void slr_forget_levels(int level);
static bool slr_savepoint_on_top(void);

/* GUC */
static char *slr_savepoint_name = NULL;
static bool slr_enabled = true;
static bool slr_enable_writeonly = true;	/* create savepoint only on write command
											 * tag (INSERT/DELETE/UPDATE) and DDL */

/* Is there an open transaction block? */
static bool slr_xact_opened = false;
static bool slr_chain_pending = false;	/* COMMIT or ROLLBACK AND CHAIN executed */
static bool slr_chain_ended = false;	/* and the transaction has ended */

/* Nesting level of the planner, the executor and the utility commands */
static int	slr_nest_level = 0;

/* What must be done at the end of the statement or of the message */
static bool slr_replace_pending = false;	/* replace the savepoint */
static bool slr_replace_at_end = false; /* can slr_ExecutorEnd() do it? */
static bool slr_check_pending = false;	/* create it if there's none on top */
static bool slr_restore_pending = false;	/* restore CurrentResourceOwner */
static bool slr_log_pending = false;	/* and log SAVEPOINT */
static bool slr_message_cb = false; /* is slr_message_end() registered? */

/*
 * Nesting levels of the subtransactions opened by an automatic savepoint, in
 * ascending order. The other ones are the savepoints of the client.
 */
typedef struct SlrLevel
{
	int			level;			/* nesting level of the subtransaction */
	bool		readonly;		/* was the transaction READ ONLY at that time? */
} SlrLevel;

static SlrLevel *slr_levels = NULL;
static int	slr_nlevels = 0;
static int	slr_maxlevels = 0;

/*
 * Module load callback
 */
void
_PG_init(void)
{
	/* Install hooks */
	prev_planner_hook = planner_hook;
	planner_hook = slr_planner;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = slr_ExecutorStart;
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = slr_ExecutorRun;
	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = slr_ExecutorEnd;
	prev_ExecutorFinish = ExecutorFinish_hook;
	ExecutorFinish_hook = slr_ExecutorFinish;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = slr_ProcessUtility;
	prev_object_access = object_access_hook;
	object_access_hook = slr_object_access;

	/* Used to know when the transaction of a COMMIT AND CHAIN is terminated */
	RegisterXactCallback(slr_xact_callback, NULL);

	/*
	 * Automatic savepoint
	 *
	 */
	DefineCustomBoolVariable(
		"pg_statement_rollback.enabled",
		"Enable automatic savepoint",
		NULL,
		&slr_enabled,
		true,
		PGC_USERSET,    /* Any user can set it */
		0,
		NULL,           /* No check hook */
		NULL,           /* No assign hook */
		NULL            /* No show hook */
	);

	DefineCustomStringVariable(
		"pg_statement_rollback.savepoint_name",
		"Name of automatic savepoint",
		NULL,
		&slr_savepoint_name,
		"PgSLRAutoSvpt",
		PGC_SUSET,     /* postmaster startup, with the SIGHUP
			        * mechanism, or from the startup packet or SQL if
			        * you're a superuser
				*/
		0,
		NULL,           /* No check hook */
		NULL,           /* No assign hook */
		NULL            /* No show hook */
	);

	DefineCustomBoolVariable(
		"pg_statement_rollback.enable_writeonly",
		"Create savepoint only on write command tag (INSERT/DELETE/UPDATE)"
		" and DDL commands. Call to function with nested write statements"
		" are fully supported.",
		NULL,
		&slr_enable_writeonly,
		true,
		PGC_USERSET,    /* Any user can set it */
		0,
		NULL,           /* No check hook */
		NULL,           /* No assign hook */
		NULL            /* No show hook */
		);
}

/*
 * Module unload callback
 */
void
_PG_fini(void)
{
	/* Uninstall hooks. */
	planner_hook = prev_planner_hook;
	ExecutorStart_hook = prev_ExecutorStart;
	ExecutorRun_hook = prev_ExecutorRun;
	ExecutorFinish_hook = prev_ExecutorFinish;
	ExecutorEnd_hook = prev_ExecutorEnd;
	ProcessUtility_hook = prev_ProcessUtility;
	object_access_hook = prev_object_access;
	UnregisterXactCallback(slr_xact_callback, NULL);
}

/*-------------------------------------------------------------------------
 * Hooks
 *-------------------------------------------------------------------------
 */

/* planner hook: functions can be executed to evaluate constant expressions */
static PlannedStmt *
slr_planner(SLR_PLANNERHOOK_PROTO)
{
	PlannedStmt *stmt = NULL;

	slr_check_chain();

	SLR_NESTED(stmt = prev_planner_hook ?
			   prev_planner_hook(SLR_PLANNERHOOK_ARGS) :
			   standard_planner(SLR_PLANNERHOOK_ARGS));

	return stmt;
}

/*
 * ProcessUtility hook: replace the automatic savepoint after the utility
 * commands, and follow the transactions and savepoints of the client.
 */
static void
slr_ProcessUtility(SLR_PROCESSUTILITY_PROTO)
{
#if PG_VERSION_NUM >= 100000
	Node	   *parsetree = pstmt->utilityStmt;
	void	   *stmt = pstmt;
#else
	void	   *stmt = parsetree;
#endif
	bool		xact_command = IsA(parsetree, TransactionStmt);
	bool		top_level;
	bool		replace;

	slr_check_chain();

	/*
	 * Is this command sent by the client? Without active portal it is executed
	 * by a function called with a function call message, or used to check a
	 * parameter in a Bind message.
	 */
	top_level = (slr_nest_level == 0 && ActivePortal != NULL &&
				 dest->mydest != DestSPI);

	/*
	 * Some commands that change the characteristics of the transaction don't
	 * work inside a subtransaction. This is what pg_dump does: BEGIN followed
	 * by SET TRANSACTION ISOLATION LEVEL ... READ ONLY.
	 *
	 * Not for a command executed by a function, that would release the
	 * subtransaction in which the calling statement is running.
	 */
	if (top_level && IsA(parsetree, VariableSetStmt) &&
		slr_savepoint_allowed() && slr_savepoint_on_top() &&
		slr_set_requires_release((VariableSetStmt *) parsetree))
		slr_replace_savepoint(PortalContext, false, false);

	SLR_NESTED(prev_ProcessUtility ?
			   prev_ProcessUtility(SLR_PROCESSUTILITY_ARGS) :
			   standard_ProcessUtility(SLR_PROCESSUTILITY_ARGS));

	/*
	 * All commands need a new savepoint except these ones. The transaction
	 * commands are handled apart.
	 */
	replace = !(xact_command || IsA(parsetree, FetchStmt) ||
				IsA(parsetree, ClosePortalStmt) || IsA(parsetree, PlannedStmt));

	if (!top_level)
	{
		/* It will be created at the end of the calling statement */
		if (replace)
			slr_request_savepoint();
		return;
	}

	/*
	 * A query executed by the command, a FETCH for example, can also have
	 * requested a savepoint. This doesn't concern the transaction commands, a
	 * ROLLBACK TO is not processed yet at this point.
	 */
	if (xact_command)
		replace = slr_transaction_stmt((TransactionStmt *) parsetree);
	else if (slr_replace_pending)
		replace = true;

	/* Too early, or the statement has been rewritten and is not terminated */
	if (!slr_is_unnamed_portal() || slr_has_more_queries(stmt))
	{
		if (replace)
			slr_request_savepoint();
		return;
	}

	slr_replace_pending = false;
	if (replace && slr_savepoint_allowed())
		slr_replace_savepoint(PortalContext, xact_command, true);
}

/*
 * ExecutorStart hook: detect the writes done by the functions.
 */
static void
slr_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	/* Functions can be executed here by the pruning of partitions */
	SLR_NESTED(prev_ExecutorStart ?
			   prev_ExecutorStart(queryDesc, eflags) :
			   standard_ExecutorStart(queryDesc, eflags));

	if (slr_nest_level > 0 && slr_enabled && slr_xact_opened &&
		slr_is_write_query(queryDesc))
		slr_request_savepoint();
}

/*
 * ExecutorRun hook: at top level, request a new savepoint if the query has
 * something to preserve.
 *
 * It is not enough to wait for slr_ExecutorEnd(). With the extended query
 * protocol the portal of a SELECT is only dropped by a later message, and if
 * this message fails before that the writes done by a function and the row locks
 * would be lost.
 */
static void
slr_ExecutorRun(SLR_EXECUTORRUN_PROTO)
{
	SLR_NESTED(prev_ExecutorRun ?
			   prev_ExecutorRun(SLR_EXECUTORRUN_ARGS) :
			   standard_ExecutorRun(SLR_EXECUTORRUN_ARGS));

	if (slr_savepoint_allowed() &&
		(slr_replace_pending || !slr_enable_writeonly ||
		 slr_is_write_query(queryDesc) || slr_has_written()))
	{
		slr_request_savepoint();
		slr_replace_at_end = slr_is_unnamed_portal();
	}
}

/* ExecutorFinish hook: AFTER triggers are executed here */
static void
slr_ExecutorFinish(QueryDesc *queryDesc)
{
	SLR_NESTED(prev_ExecutorFinish ?
			   prev_ExecutorFinish(queryDesc) :
			   standard_ExecutorFinish(queryDesc));
}

/*
 * ExecutorEnd hook: replace the automatic savepoint if slr_ExecutorRun() has
 * asked for it and slr_message_end() has not done it in the meantime.
 *
 * If the statement of the client has been rewritten by a rule into several
 * queries wait for the last one, a savepoint created now would keep the work of
 * this query when a following one fails.
 */
static void
slr_ExecutorEnd(QueryDesc *queryDesc)
{
	if (slr_replace_pending && slr_replace_at_end && slr_nest_level == 0 &&
		!slr_has_more_queries(queryDesc->plannedstmt))
	{
		slr_replace_pending = false;

		/*
		 * PortalContext is not set when we are called by the drop of the
		 * portal, but the QueryDesc of a top level query is always allocated
		 * in the memory context of its portal.
		 */
		if (slr_savepoint_allowed())
			slr_replace_savepoint(GetMemoryChunkContext(queryDesc), false, true);
	}

	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
}

/*
 * object_access hook: detect the functions that the client calls directly with
 * a function call message (fastpath), this is what the large object API of the
 * drivers does. No other hook is called when they are written in C. Have
 * slr_message_end() called after the execution to look at what they have done.
 */
static void
slr_object_access(ObjectAccessType access, Oid classId, Oid objectId,
				  int subId, void *arg)
{
	if (prev_object_access)
		prev_object_access(access, classId, objectId, subId, arg);

	if (access == OAT_FUNCTION_EXECUTE && ActivePortal == NULL &&
		slr_nest_level == 0 && slr_enabled && slr_xact_opened)
		slr_register_message_end();
}

/*-------------------------------------------------------------------------
 * What must be done
 *-------------------------------------------------------------------------
 */

/*
 * Follow the transactions and savepoints of the client, after the execution of
 * the command. Note that PostgreSQL only really processes it once the portal is
 * dropped. Return true if a new automatic savepoint must be created now.
 */
static bool
slr_transaction_stmt(TransactionStmt *stmt)
{
	bool		same_name = false;

	if (stmt->kind == TRANS_STMT_SAVEPOINT || stmt->kind == TRANS_STMT_RELEASE)
	{
#if PG_VERSION_NUM >= 110000
		same_name = (strcmp(stmt->savepoint_name, slr_savepoint_name) == 0);
#else
		ListCell   *cell;

		foreach(cell, stmt->options)
		{
			DefElem    *elem = lfirst(cell);

			if (strcmp(elem->defname, "savepoint_name") == 0)
				same_name = (strcmp(strVal(elem->arg), slr_savepoint_name) == 0);
		}
#endif
	}

	switch (stmt->kind)
	{
		case TRANS_STMT_BEGIN:
		case TRANS_STMT_START:
			/* Just a warning if there's already a transaction */
			if (slr_xact_opened)
				return false;
			slr_xact_opened = true;
			return true;

		case TRANS_STMT_COMMIT:
		case TRANS_STMT_ROLLBACK:
		case TRANS_STMT_PREPARE:
			slr_xact_opened = false;
			slr_forget_levels(0);
#if PG_VERSION_NUM >= 120000
			/* A new transaction will be opened, see slr_check_chain() */
			if (stmt->chain)
			{
				slr_chain_pending = true;
				slr_chain_ended = false;
				slr_register_message_end();
			}
#endif
			return false;

		case TRANS_STMT_SAVEPOINT:

			/*
			 * We need our own savepoint above the one of the client. Even if
			 * the extension is disabled, remember that this level is used by
			 * the client, unless it takes the name of the automatic savepoint:
			 * it is then handled as such.
			 */
			slr_forget_levels(GetCurrentTransactionNestLevel());
			if (same_name)
				slr_push_level(GetCurrentTransactionNestLevel());
			return !same_name;

		case TRANS_STMT_RELEASE:

			/*
			 * The automatic savepoint created after the savepoint of the client
			 * is released with it. The one that is now on top is older than the
			 * changes done since the savepoint of the client, a ROLLBACK TO it
			 * would discard them: replace it.
			 *
			 * If the client has released the last automatic savepoint, the next
			 * statement that needs one will create it.
			 */
			if (same_name && slr_nlevels > 0)
				slr_forget_levels(slr_levels[slr_nlevels - 1].level);
			return !(same_name && slr_nlevels == 0);

		case TRANS_STMT_ROLLBACK_TO:

			/*
			 * If this is a savepoint of the client there's no more automatic
			 * savepoint above it. It can only be created once the rollback has
			 * been processed.
			 */
			slr_check_pending = true;
			slr_register_message_end();
			return false;

		default:

			/*
			 * COMMIT or ROLLBACK PREPARED are not allowed in a transaction
			 * block. If there's one it is still open after the error.
			 */
			return false;
	}
}

/* Value given to a SET command, NULL if there's none (DEFAULT or RESET) */
static char *
slr_set_value(Node *arg)
{
	VariableSetStmt *stmt;

	if (arg == NULL)
		return NULL;

	stmt = makeNode(VariableSetStmt);
	stmt->kind = VAR_SET_VALUE;
	stmt->name = "transaction_isolation";
	stmt->args = list_make1(arg);

	return ExtractSetVariableArgs(stmt);
}

/*
 * Must the automatic savepoint be released for this SET command to work?
 *
 * This is the case of the commands that change the characteristics of the
 * transaction.  But once the savepoint is released and if the command fails
 * there's nothing to go back to and the whole transaction is lost.  So keep it
 * when the command will be refused by PostgreSQL in all cases: the isolation
 * level, the deferrable mode and the snapshot can only be set before the first
 * query of the transaction, and not inside a savepoint of the client.  Before
 * that there's nothing to lose.
 */
static bool
slr_set_requires_release(VariableSetStmt *stmt)
{
	List	   *items = NIL;
	ListCell   *lc;
	bool		too_late;
	bool		result = false;

	/* Can't be changed anymore if READ ONLY, and nothing to do if it's the same */
	if (stmt->name == NULL || XactReadOnly)
		return false;

	/* There's a savepoint of the client below the automatic one */
	too_late = (FirstSnapshotSet || GetCurrentTransactionNestLevel() > 2);

	if (strcmp(stmt->name, "TRANSACTION SNAPSHOT") == 0)
		return !too_late;

	if (strcmp(stmt->name, "TRANSACTION") == 0)
		items = stmt->args;
	else if (pg_strcasecmp(stmt->name, "transaction_isolation") == 0 ||
			 pg_strcasecmp(stmt->name, "transaction_read_only") == 0 ||
			 pg_strcasecmp(stmt->name, "transaction_deferrable") == 0)
	{
		Node	   *arg = NULL;

		/* several values are refused by PostgreSQL */
		if (list_length(stmt->args) > 1)
			return false;
		if (stmt->args != NIL)
			arg = (Node *) linitial(stmt->args);

		items = list_make1(makeDefElem(pstrdup(stmt->name), arg
#if PG_VERSION_NUM >= 100000
									   , -1
#endif
									   ));
	}

	foreach(lc, items)
	{
		DefElem    *item = (DefElem *) lfirst(lc);
		char	   *value = slr_set_value(item->arg);

		if (pg_strcasecmp(item->defname, "transaction_isolation") == 0)
		{
			static const struct
			{
				const char *name;
				int			level;
			}			levels[] = {
				{"serializable", XACT_SERIALIZABLE},
				{"repeatable read", XACT_REPEATABLE_READ},
				{"read committed", XACT_READ_COMMITTED},
				{"read uncommitted", XACT_READ_UNCOMMITTED}
			};
			int			level = -1;
			int			i;

			if (value != NULL)
			{
				for (i = 0; i < lengthof(levels); i++)
					if (pg_strcasecmp(value, levels[i].name) == 0)
						level = levels[i].level;

				/* invalid value */
				if (level == -1)
					return false;
			}

			/* Setting the current isolation level is always accepted */
			if (level != XactIsoLevel)
			{
				if (too_late)
					return false;
				result = true;
			}
		}
		else if (pg_strcasecmp(item->defname, "transaction_deferrable") == 0)
		{
			bool		deferrable;

			if (too_late || (value != NULL && !parse_bool(value, &deferrable)))
				return false;
			result = true;
		}
		else if (pg_strcasecmp(item->defname, "transaction_read_only") == 0)
		{
			bool		readonly = false;

			if (value != NULL && !parse_bool(value, &readonly))
				return false;

			/* READ ONLY must not be limited to the automatic savepoint */
			if (readonly)
				result = true;
		}
	}

	return result;
}

/*
 * Check if the query implies a write, or a lock of rows, to any table.
 */
static bool
slr_is_write_query(QueryDesc *queryDesc)
{
	ListCell   *l;

	foreach(l, queryDesc->plannedstmt->rtable)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(l);
		AclMode		perms = 0;

		if (rte->rtekind != RTE_RELATION)
			continue;

#if PG_VERSION_NUM < 160000
		perms = rte->requiredPerms;
#else

		/*
		 * There's no permission information for the children of a partitioned
		 * or inherited table, permissions are checked on the parent only.
		 */
		if (rte->perminfoindex != 0)
			perms = getRTEPermissionInfo(queryDesc->plannedstmt->permInfos,
										 rte)->requiredPerms;
#endif

		if ((perms & (~ACL_SELECT)) != 0)
			return true;
	}

	return false;
}

/*
 * The statements of the simple query protocol always use the unnamed portal and
 * the cursors of the functions never do. The other portals can't be told from a
 * cursor by their name. Note that a function can be executed at nesting level 0
 * by a function call message, or by a Bind message to check the constraint of a
 * domain: changing the subtransaction there would crash the backend.
 */
static bool
slr_is_unnamed_portal(void)
{
	return (ActivePortal != NULL && PortalContext != NULL &&
			ActivePortal->name[0] == '\0');
}

/*
 * Returns true when the query, or the utility command, is one of those that
 * a rule has made of a single statement and it is not the last of them.
 */
static bool
slr_has_more_queries(void *stmt)
{
	/* a query closed by another statement is not part of the active portal */
	return (ActivePortal != NULL && list_length(ActivePortal->stmts) > 1 &&
			list_member_ptr(ActivePortal->stmts, stmt) &&
			llast(ActivePortal->stmts) != stmt);
}

/*
 * Has something been written since the creation of the automatic savepoint?
 *
 * The functions written in C can write without any call to the executor or to
 * ProcessUtility, the large object ones for example. But a write can't be done
 * without a transaction id, and the subtransaction of the automatic savepoint
 * gets its own one at this moment.
 */
static bool
slr_has_written(void)
{
	return (slr_savepoint_on_top() &&
			TransactionIdIsValid(GetCurrentTransactionIdIfAny()));
}

/*
 * COMMIT and ROLLBACK AND CHAIN open a new transaction, but only once the
 * current one has ended, after the execution of the command. The deferred
 * triggers are executed in the meantime and must not see a transaction as open.
 * Detect the end of the transaction with slr_xact_callback(), and mark the new
 * one as open before the next statement or at the end of the message. There's no
 * new transaction if the commit has failed.
 */
static void
slr_xact_callback(XactEvent event, void *arg)
{
	if (slr_chain_pending &&
		(event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT))
		slr_chain_ended = true;
}

static void
slr_check_chain(void)
{
	if (!slr_chain_ended)
		return;

	slr_chain_pending = false;
	slr_chain_ended = false;
	slr_xact_opened = IsTransactionBlock();

	/* Same as after a BEGIN, the message is not terminated at this point */
	slr_check_pending = true;
}

/*-------------------------------------------------------------------------
 * Handling of the savepoint
 *-------------------------------------------------------------------------
 */

/*
 * Automatic savepoints can only be used by a top level statement of a valid
 * transaction block. PostgreSQL terminates the session with a FATAL error if a
 * savepoint is defined or released in any other state.
 *
 * They are useless in a READ ONLY transaction: pg_dump, hot standby, etc. Unless
 * it has written something before to become READ ONLY, or to a temporary table.
 */
static bool
slr_savepoint_allowed(void)
{
	return (slr_enabled && slr_xact_opened && slr_nest_level == 0 &&
			IsTransactionBlock() && !IsAbortedTransactionBlockState() &&
			(!XactReadOnly ||
			 TransactionIdIsValid(GetTopTransactionIdIfAny())));
}

/*
 * Ask for a new savepoint at the end of the statement, or before the next
 * message of the client is read at the latest.
 *
 * The request never outlives the message of the client. After an error the rest
 * of the message is always skipped and slr_message_end() drops the request, it
 * must not be handled by the ROLLBACK TO that follows in the middle of its own
 * rollback.
 */
static void
slr_request_savepoint(void)
{
	slr_replace_pending = true;
	slr_register_message_end();
}

/*
 * Replace the automatic savepoint at the end of a statement, or just release it
 * if create is false. The caller has verified that slr_savepoint_allowed().
 *
 * This changes the current resource owner, and deletes the one of the released
 * savepoint. The end of the statement must be executed with the former one, the
 * one of the portal, and PortalRun() puts back the one it has saved when it
 * returns, which may not exist anymore. So the resource owner of the current
 * (sub)transaction can only be set once all of that is done.
 *
 * There's no hook to do that so we rely on two memory context callbacks, the
 * first one to be called does the work:
 *
 * - the portal memory context, deleted at the end of the statement with the
 *   simple query protocol.
 * - the message memory context, see slr_message_end(). With the extended query
 *   protocol the portal is still there when the next message is processed, and
 *   until the client closes it if it is named.
 */
static void
slr_replace_savepoint(MemoryContext portalContext, bool xact_command, bool create)
{
	ResourceOwner oldowner = CurrentResourceOwner;
	MemoryContext oldcontext = CurrentMemoryContext;
	MemoryContextCallback *cb;

	/* make sure that the transaction command has been processed */
	if (xact_command)
	{
		CommitTransactionCommand();
		CommandCounterIncrement();
		MemoryContextSwitchTo(oldcontext);
	}

	slr_release_savepoint();
	if (create)
	{
		slr_define_savepoint();
		slr_log_pending = true;
	}

	CurrentResourceOwner = oldowner;
	slr_restore_pending = true;

	cb = MemoryContextAlloc(portalContext, sizeof(MemoryContextCallback));
	cb->arg = NULL;
	cb->func = slr_restore_resowner;
	MemoryContextRegisterResetCallback(portalContext, cb);
	slr_register_message_end();
}

/*
 * Memory context callback, see slr_replace_savepoint(). The resource owner is
 * not saved anywhere because it could have been deleted since: always take the
 * one of the current (sub)transaction.
 */
static void
slr_restore_resowner(void *arg)
{
	bool		log = slr_log_pending;

	if (!slr_restore_pending)
		return;

	slr_restore_pending = false;
	slr_log_pending = false;

	if (CurTransactionResourceOwner != NULL)
		CurrentResourceOwner = CurTransactionResourceOwner;

	if (log && slr_enabled && slr_xact_opened)
		slr_log("SAVEPOINT");
}

/* Have slr_message_end() called before the next message of the client is read */
static void
slr_register_message_end(void)
{
	MemoryContextCallback *cb;

	if (MessageContext == NULL || slr_message_cb)
		return;

	cb = MemoryContextAlloc(MessageContext, sizeof(MemoryContextCallback));
	cb->arg = NULL;
	cb->func = slr_message_end;
	MemoryContextRegisterResetCallback(MessageContext, cb);
	slr_message_cb = true;
}

/*
 * Message memory context callback, also called after an error. No portal is
 * running at this point, so there's no resource owner to preserve. Do all that
 * the hooks were not able to do.
 */
static void
slr_message_end(void *arg)
{
	bool		replace;

	slr_message_cb = false;
	slr_restore_resowner(NULL);
	slr_check_chain();

	replace = (slr_replace_pending || slr_has_written() ||
			   (slr_check_pending && !slr_savepoint_on_top()));

	slr_replace_pending = false;
	slr_replace_at_end = false;
	slr_check_pending = false;

	if (replace && slr_savepoint_allowed())
	{
		slr_release_savepoint();
		slr_define_savepoint();
		slr_log("SAVEPOINT");
	}
}

/* Open the subtransaction of an automatic savepoint */
static void
slr_define_savepoint(void)
{
	MemoryContext oldcontext = CurrentMemoryContext;

	elog(DEBUG1, "RSL: adding savepoint %s.", slr_savepoint_name);

	/*
	 * PostgreSQL 18+ remembers the current memory context and switches back to
	 * it when the subtransaction is cleaned up after an error. The context of
	 * the portal will not exist anymore at that time, so use one that outlives
	 * the subtransaction.
	 */
	MemoryContextSwitchTo(CurTransactionContext);

	DefineSavepoint(slr_savepoint_name);
	CommitTransactionCommand();
	CommandCounterIncrement();

	/* PortalRunMulti() expects to find the context of the portal */
	MemoryContextSwitchTo(oldcontext);

	slr_push_level(GetCurrentTransactionNestLevel());
}

/* Release the automatic savepoint if there's one on top of the stack */
static void
slr_release_savepoint(void)
{
	MemoryContext oldcontext = CurrentMemoryContext;

	if (!slr_savepoint_on_top())
		return;

	/*
	 * A SET TRANSACTION READ ONLY executed by a function or a DO block is local
	 * to the subtransaction of the automatic savepoint. Releasing it would
	 * silently bring the transaction back to READ WRITE, so keep it, the new
	 * savepoint is created above.
	 */
	if (XactReadOnly && !slr_levels[slr_nlevels - 1].readonly)
		return;

	elog(DEBUG1, "RSL: releasing savepoint %s.", slr_savepoint_name);

#if PG_VERSION_NUM >= 110000
	ReleaseSavepoint(slr_savepoint_name);
#elif PG_VERSION_NUM >= 100000
	ReleaseSavepoint(list_make1(makeDefElem("savepoint_name",
											(Node *) makeString(slr_savepoint_name), -1)));
#else
	ReleaseSavepoint(list_make1(makeDefElem("savepoint_name",
											(Node *) makeString(slr_savepoint_name))));
#endif
	CommitTransactionCommand();
	CommandCounterIncrement();

	MemoryContextSwitchTo(oldcontext);

	slr_nlevels--;

	/* Manually log the order if needed */
	slr_log("RELEASE");
}

static void
slr_log(const char *kind)
{
	bool was_logged = false;

	/* transaction stmt are only logged for log_statement = ALL */
	if (LOGSTMT_ALL <= log_statement)
	{
		ereport(LOG, (errmsg("statement: %s %s; /* automatic savepoint */",
					kind, slr_savepoint_name),
					errhidestmt(true)));
		was_logged = true;
	}

	/*
	 * If log_duration and log_min_duration_statement is st to 0, always log
	 * these queries. We don't compute the actual duration for now, but it could
	 * be added if needed.  The main problem to compute duration is that the
	 * SAVEPOINT creation is actually done in two steps, which makes the timing
	 * not really meaningful.  Instead, display a "0.01" as duration.
	 */
	if (log_duration || log_min_duration_statement == 0)
	{
		if (was_logged)
			ereport(LOG,
					(errmsg("duration: %s ms", "0.01"),
						errhidestmt(true)));
		else
			ereport(LOG,
					(errmsg("duration: %s ms  statement: %s %s; /* automatic savepoint */",
						"0.01", kind, slr_savepoint_name),
						errhidestmt(true)));
	}
}

/*-------------------------------------------------------------------------
 * Stack of the automatic savepoints
 *-------------------------------------------------------------------------
 */

/* Remember that this nesting level has been opened by an automatic savepoint */
static void
slr_push_level(int level)
{
	slr_forget_levels(level);

	if (slr_nlevels == slr_maxlevels)
	{
		int			newmax = (slr_maxlevels == 0) ? 16 : slr_maxlevels * 2;

		if (slr_levels == NULL)
			slr_levels = MemoryContextAlloc(TopMemoryContext, newmax * sizeof(SlrLevel));
		else
			slr_levels = repalloc(slr_levels, newmax * sizeof(SlrLevel));
		slr_maxlevels = newmax;
	}
	slr_levels[slr_nlevels].level = level;
	slr_levels[slr_nlevels].readonly = XactReadOnly;
	slr_nlevels++;
}

/* Forget the automatic savepoints at the given nesting level and above */
static void
slr_forget_levels(int level)
{
	while (slr_nlevels > 0 && slr_levels[slr_nlevels - 1].level >= level)
		slr_nlevels--;
}

/*
 * Is the current subtransaction an automatic savepoint? If this is not the case
 * it must not be released: ReleaseSavepoint() would search for an older one and
 * release it with all the savepoints that the client has created since.
 */
static bool
slr_savepoint_on_top(void)
{
	int			level = GetCurrentTransactionNestLevel();

	/* Levels above have been closed by a RELEASE or a ROLLBACK TO */
	slr_forget_levels(level + 1);

	return (slr_nlevels > 0 && slr_levels[slr_nlevels - 1].level == level);
}
