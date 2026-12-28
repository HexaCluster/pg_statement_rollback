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
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
#include "commands/portalcmds.h"
#include "executor/executor.h"
#include "nodes/pg_list.h"
#include "optimizer/planner.h"
#include "tcop/pquery.h"
#include "tcop/utility.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#if PG_VERSION_NUM < 110000
#include "nodes/makefuncs.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#endif

#if PG_VERSION_NUM < 90500
#error Minimum version of PostgreSQL required is 9.5
#endif

/* Define ProcessUtility hook proto/parameters following the PostgreSQL version */
#if PG_VERSION_NUM >= 140000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
                                       bool readOnlyTree, \
                                        ProcessUtilityContext context, ParamListInfo params, \
                                        QueryEnvironment *queryEnv, DestReceiver *dest, \
                                        QueryCompletion *qc
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc
#if PG_VERSION_NUM >= 190000
#define SLR_PLANNERHOOK_PROTO Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams, ExplainState *es
#define SLR_PLANNERHOOK_ARGS parse, query_string, cursorOptions, boundParams, es
#else
#define SLR_PLANNERHOOK_PROTO Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams
#define SLR_PLANNERHOOK_ARGS parse, query_string, cursorOptions, boundParams
#endif
#else
#if PG_VERSION_NUM >= 130000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
					ProcessUtilityContext context, ParamListInfo params, \
					QueryEnvironment *queryEnv, DestReceiver *dest, \
					QueryCompletion *qc
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, context, params, queryEnv, dest, qc
#define SLR_PLANNERHOOK_PROTO Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams
#define SLR_PLANNERHOOK_ARGS parse, query_string, cursorOptions, boundParams
#else
#define SLR_PLANNERHOOK_PROTO Query *parse, int cursorOptions, ParamListInfo boundParams
#define SLR_PLANNERHOOK_ARGS parse, cursorOptions, boundParams
#if PG_VERSION_NUM >= 100000
#define SLR_PROCESSUTILITY_PROTO PlannedStmt *pstmt, const char *queryString, \
					ProcessUtilityContext context, ParamListInfo params, \
					QueryEnvironment *queryEnv, DestReceiver *dest, \
					char *completionTag
#define SLR_PROCESSUTILITY_ARGS pstmt, queryString, context, params, queryEnv, dest, completionTag
#elif PG_VERSION_NUM >= 90300
#define SLR_PROCESSUTILITY_PROTO Node *parsetree, const char *queryString, \
                                        ProcessUtilityContext context, ParamListInfo params, \
					DestReceiver *dest, char *completionTag
#define SLR_PROCESSUTILITY_ARGS parsetree, queryString, context, params, dest, completionTag
#else
#define SLR_PROCESSUTILITY_PROTO Node *parsetree, const char *queryString, \
                                        ParamListInfo params, bool isTopLevel, \
					DestReceiver *dest, char *completionTag
#define SLR_PROCESSUTILITY_ARGS parsetree, queryString, params, isTopLevel, dest, completionTag
#endif
#endif
#endif

PG_MODULE_MAGIC;

#if PG_VERSION_NUM >= 90500
#define IN_PARALLEL_WORKER (ParallelWorkerNumber >= 0)
#endif

/* Variables to saved hook values in case of unload */
static planner_hook_type prev_planner_hook = NULL;
static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ExecutorRun_hook_type prev_ExecutorRun = NULL;
static ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static ExecutorFinish_hook_type prev_ExecutorFinish = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;
static emit_log_hook_type prev_log_hook = NULL;

/* Functions used with hooks */
static void slr_ExecutorStart(QueryDesc *queryDesc, int eflags);
static void slr_ExecutorEnd(QueryDesc *queryDesc);
static void slr_ExecutorRun(QueryDesc *queryDesc, ScanDirection direction,
#if PG_VERSION_NUM >= 90600
                 uint64 count
#else
                 long count
#endif
#if PG_VERSION_NUM >= 100000 && PG_VERSION_NUM < 180000
                 ,bool execute_once
#endif
	);
static void slr_ExecutorFinish(QueryDesc *queryDesc);
static void slr_ProcessUtility(SLR_PROCESSUTILITY_PROTO);
static PlannedStmt* slr_planner(SLR_PLANNERHOOK_PROTO);
static void disable_differed_slr(ErrorData *edata);

/* Functions */
void	_PG_init(void);
void	_PG_fini(void);
void    slr_save_resowner(void);
void    slr_restore_resowner(void);
void    slr_add_savepoint(void);
void    slr_release_savepoint(void);
static void slr_log(const char *kind);
static void slr_chain_add_savepoint(void *arg);
static void slr_reset_resowner(void *arg);
static void slr_register_reset_resowner(MemoryContext context);
bool slr_is_write_query(QueryDesc *queryDesc);
static bool slr_has_more_queries(void *stmt);
static bool slr_set_transaction_will_fail(VariableSetStmt *stmt);

#if PG_VERSION_NUM >= 160000
RTEPermissionInfo *localGetRTEPermissionInfo(List *rteperminfos, RangeTblEntry *rte);
#endif

/* Global variables for automatic savepoint */
static char    *slr_savepoint_name = NULL;
static bool    slr_enabled        = true;
static bool    slr_xact_opened    = false;
static bool    slr_pending = false; /* Has an automatic savepoint been created? */
static bool    slr_defered_save_resowner = false; /* has defered savepoint */
static bool    slr_enable_writeonly = true; /* create savepoint only on write command
					tag (INSERT/DELETE/UPDATE) and DDL */
static int      slr_nest_executor_level = 0;
static bool     slr_planner_done = false;
static int      slr_nest_planner_level = 0;
static ResourceOwner oldresowner = NULL;
static ResourceOwner newresowner = NULL;
static MemoryContext slrPortalContext = NULL;
static bool     slr_chain_pending = false; /* AND CHAIN, savepoint to create */
static bool     slr_released_in_portal = false; /* savepoint released alone */

/*
 * Resource owner and portal memory context saved by slr_ExecutorStart() for a
 * top level query, until slr_ExecutorEnd() of the same query uses them.  There
 * can be several at the same time: the query of a suspended portal ends when
 * the portal is closed, after other statements have started and ended.  Each
 * entry lives in the memory context of its query and removes itself from the
 * list when this context goes away.
 */
typedef struct SlrSavedOwner
{
	QueryDesc	   *queryDesc;
	ResourceOwner	resowner;
	MemoryContext	portalContext;
	struct SlrSavedOwner *next;
	MemoryContextCallback cb;
} SlrSavedOwner;

static SlrSavedOwner *slr_saved_owners = NULL;

static void slr_save_query_resowner(QueryDesc *queryDesc);
static SlrSavedOwner *slr_find_saved_owner(QueryDesc *queryDesc);
static void slr_forget_saved_owner(void *arg);

/*
 * Module load callback
 */
void
_PG_init(void)
{

	/*
	 * Install hooks.
	 */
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
	prev_log_hook = emit_log_hook;
	emit_log_hook = disable_differed_slr;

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
	emit_log_hook = prev_log_hook;

}

/* Keep track that the planner stage is fully terminated */
static PlannedStmt*
slr_planner(SLR_PLANNERHOOK_PROTO)
{
	PlannedStmt *stmt = NULL;

	/*
	 * For planners at executor level 0, remember that
	 * we didn't finish the planner stage yet
	 */
	if (slr_nest_executor_level == 0 && slr_nest_planner_level == 0)
		slr_planner_done = false;

	slr_nest_planner_level++;
	elog(DEBUG1, "RSL: increase nest planner level (slr_nest_executor_level %d, slr_nest_planner_level %d, slr_planner_done %d).",
			slr_nest_executor_level, slr_nest_planner_level, slr_planner_done);

	PG_TRY();
	{
		if (prev_planner_hook)
			stmt = prev_planner_hook(SLR_PLANNERHOOK_ARGS);
		else
			stmt = standard_planner(SLR_PLANNERHOOK_ARGS);
	}
	PG_CATCH();
	{
		/*
		 * The planner can fail, for example when it evaluates a constant
		 * expression.  The nesting level must be restored, otherwise it
		 * never comes back to 0 and no automatic savepoint is created for
		 * the rest of the session.  A failed top level planner stage is
		 * terminated too: a following statement that runs a cached plan
		 * does not come back here to say so.
		 */
		slr_nest_planner_level--;
		if (slr_nest_executor_level == 0 && slr_nest_planner_level == 0)
			slr_planner_done = true;
		PG_RE_THROW();
	}
	PG_END_TRY();

	slr_nest_planner_level--;

	/* Remember that the planner stage is now done */
	if (slr_nest_executor_level == 0 && slr_nest_planner_level == 0)
	{
		elog(DEBUG1, "RSL: planner_hook mark planner stage as done.");
		slr_planner_done = true;
	}

	return stmt;
}

static void
slr_ProcessUtility(SLR_PROCESSUTILITY_PROTO)
{
#if PG_VERSION_NUM >= 100000
	Node *parsetree = pstmt->utilityStmt;
#endif
	bool release_add_savepoint = false;
	bool add_savepoint = false;
	bool released_by_client = false;
	bool chain = false;
	bool rollback_to_client = false;
	bool released_for_set = false;

	/*
	 * Generic detection of dumps (and, more generally, of read-only work)
	 * instead of matching application_name against "pg_dump"/"pg_dumpbinary".
	 *
	 * Statement-level rollback is meaningless in a read-only transaction:
	 * there is no DML whose effects could ever need to be preserved across a
	 * later statement failure.  We therefore stop creating automatic
	 * savepoints as soon as the transaction is read-only (XactReadOnly).  This
	 * covers pg_dump, pg_dumpbinary, pg_dumpall, pg_restore --data-only of a
	 * read-only export, renamed binaries, third-party logical dumpers, sessions
	 * opened with READ ONLY, read-only roles (default_transaction_read_only)
	 * and hot standbys -- without relying on a hard-coded application_name.
	 *
	 * pg_dump opens its session with a bare "BEGIN" immediately followed by
	 * "SET TRANSACTION ISOLATION LEVEL ... READ ONLY" (and, for parallel
	 * dumps, "SET TRANSACTION SNAPSHOT").  At BEGIN time the transaction is not
	 * yet read-only, so the automatic initial savepoint is created as usual --
	 * which is required for the regression tests, where the very first
	 * statement of a transaction may fail and still be rolled back with
	 * "ROLLBACK TO <savepoint>".  That initial savepoint opens a subtransaction
	 * and would make the following "SET TRANSACTION ..." fail ("must not be
	 * called in a subtransaction").  We handle this just below by releasing the
	 * automatic savepoint right before such a command runs; the !XactReadOnly
	 * gates further down then prevent it (and any other savepoint) from being
	 * recreated once the transaction has been switched to READ ONLY.
	 *
	 * This is only done for a top level statement.  A SET TRANSACTION run
	 * from a DO block or a function is nested in the statement that called
	 * it: releasing the savepoint there would commit the subtransaction the
	 * caller is running in, in the middle of an SPI call, and crash the
	 * backend.  PostgreSQL then applies its usual rules to the nested
	 * command, which works or fails with a regular error.
	 */
	if (slr_enabled && slr_pending && slr_nest_executor_level == 0 &&
		dest->mydest != DestSPI && IsA(parsetree, VariableSetStmt))
	{
		VariableSetStmt *setstmt = (VariableSetStmt *) parsetree;

		if (setstmt->name != NULL &&
			(strcmp(setstmt->name, "TRANSACTION") == 0 ||
			 strcmp(setstmt->name, "TRANSACTION SNAPSHOT") == 0) &&
			!slr_set_transaction_will_fail(setstmt))
		{
			ResourceOwner subxactowner = CurTransactionResourceOwner;
			ResourceOwner portalowner = CurrentResourceOwner;

			elog(DEBUG1, "RSL: releasing automatic savepoint before SET %s.",
					setstmt->name);
			slr_release_savepoint();
			released_for_set = !slr_pending;

			/*
			 * The release above has deleted the resource owner of the
			 * automatic savepoint, and PortalRun() saved a pointer to it
			 * when it started this statement: it puts that pointer back
			 * in CurrentResourceOwner once the statement is done.  The
			 * next statement would then use a resource owner that no
			 * longer exists.  Here no savepoint is created afterwards, so
			 * nothing else repairs it.
			 *
			 * Register a callback that installs the resource owner of the
			 * enclosing transaction once PortalRun() has returned.  The
			 * portal memory context, used by slr_add_savepoint(), is not
			 * enough: with the extended query protocol the portal is still
			 * there when the next Parse message is processed.  The message
			 * memory context is reset before each protocol message, so the
			 * callback is registered on both and runs once.
			 *
			 * The statement itself keeps running with the resource owner
			 * of its portal, which the release has moved under the
			 * enclosing transaction.
			 */
			if (!slr_pending)
			{
				if (portalowner != subxactowner)
					CurrentResourceOwner = portalowner;

				/*
				 * A portal created before this statement can still hold
				 * the callback of slr_add_savepoint(), with the released
				 * resource owner as the one to restore.
				 */
				if (newresowner == subxactowner)
					newresowner = NULL;

				slr_register_reset_resowner(PortalContext);
				slr_register_reset_resowner(MessageContext);
				slr_released_in_portal = true;
			}
		}
	}

	/* SPI calls are internal */
	if (dest->mydest == DestSPI
#if PG_VERSION_NUM >= 90500
			|| IN_PARALLEL_WORKER
#endif
		)
	{
		/* do nothing */
	}
	/*
	 * save the current resowner, all caches are associated to it, it'll be
	 * restored after the automatic SAVEPOINT will be created
	 */
	else if (IsA(parsetree, TransactionStmt))
	{
		TransactionStmt *stmt = (TransactionStmt *) parsetree;
		char       *name = NULL;
#if PG_VERSION_NUM < 110000
		ListCell   *cell;
#endif

		/* detect if we are in a transaction or not */
		switch (stmt->kind)
		{
			case TRANS_STMT_PREPARE:
				/* Savepoints do not work with 2PC, so disable automatic
				 * savepoint.  Since a PREPARE TRANSACTION will actually
				 * detach the transaction from the current session, the
				 * transaction is not opened anymore anyway. */
				elog(DEBUG1, "RSL: mark the transaction as closed with PREPARE.");
				slr_xact_opened = false;
				break;
			case TRANS_STMT_BEGIN:
			case TRANS_STMT_START:
				elog( DEBUG1, "RSL: start transaction (slr_nest_executor_level %d, slr_xact_opened %d, kind %d).",
						slr_nest_executor_level, slr_xact_opened, stmt->kind);
				/*
				* we'll need to add a savepoint after the utility execution,
				* but only if this is a top level statement, and we're not
				* already in transaction
				*/
				if (slr_enabled && slr_nest_executor_level == 0 && !slr_xact_opened)
					add_savepoint = true;

				/* mark the transaction as opened in all cases */
				elog(DEBUG1, "RSL: mark the transaction as opened with BEGIN/START.");
				slr_xact_opened = true;
				break;
			case TRANS_STMT_COMMIT:
			case TRANS_STMT_COMMIT_PREPARED:
			case TRANS_STMT_ROLLBACK_PREPARED:
			case TRANS_STMT_ROLLBACK:
				elog(DEBUG1, "RSL: mark the transaction as closed with ROLLBACK.");
				slr_xact_opened = false;
				/* any existing SAVEPOINT will automatically be released */
				slr_pending = false;
#if PG_VERSION_NUM >= 120000
				/* AND CHAIN starts a new transaction, see below */
				if ((stmt->kind == TRANS_STMT_COMMIT ||
					 stmt->kind == TRANS_STMT_ROLLBACK) && stmt->chain &&
					slr_nest_executor_level == 0 && dest->mydest != DestSPI)
					chain = true;
#endif
				break;
			case TRANS_STMT_SAVEPOINT:
			case TRANS_STMT_ROLLBACK_TO:
				/* At this point, previous command (either DML or utility) will
				* have opened a SAVEPOINT (if a transaction is opened,
				* otherwise client's SAVEPOINT order will fail anyway).
				*
				* So if client send a SAVEPOINT order, next
				* slr_release_savepoint will release both our savepoint and
				* the client's one, since the client's one will be contained
				* in our own.  We could release our own now, but if the
				* command fails for any reason, the transaction will be
				* irrevocably dead.
				*
				* So our only option is to force adding our own savepoint
				* a second time after user's one if it succeed, but without
				* releasing it before.  This will
				* keep client's savepoint alive and still being able to do our
				* statement rollback.  Unfortunately, it means that we'll have
				* to pile up as many automatic savepoints as the client runs
				* SAVEPOINT commands in its transaction.
				*
				* We will not issue the SAVEPOINT if the client is using the
				* same SAVEPOINT name as our automatic SAVEPOINT/
				*
				* ROLLBACK TO a savepoint of the client is noted here too,
				* see below after the execution of the command.  Nothing has
				* to be done when the target is the automatic savepoint,
				* ROLLBACK TO keeps it.
				*/
#if PG_VERSION_NUM >= 110000
				name = pstrdup(stmt->savepoint_name);
#else
				foreach(cell, stmt->options)
				{
					DefElem    *elem = lfirst(cell);

					if (strcmp(elem->defname, "savepoint_name") == 0)
						name = strVal(elem->arg);
				}
#endif
				if (slr_enabled && name != NULL &&
						strcmp(name, slr_savepoint_name) != 0)
				{
					if (stmt->kind == TRANS_STMT_SAVEPOINT)
						add_savepoint = true;
					else
						rollback_to_client = true;
				}
				break;
			case TRANS_STMT_RELEASE:
				/*
				 * Nothing to do on RELEASE SAVEPOINT call, unless the client
				 * releases the automatic savepoint itself: it must not be
				 * released a second time by the next statement.
				 */
#if PG_VERSION_NUM >= 110000
				name = stmt->savepoint_name;
#else
				foreach(cell, stmt->options)
				{
					DefElem    *elem = lfirst(cell);

					if (strcmp(elem->defname, "savepoint_name") == 0)
						name = strVal(elem->arg);
				}
#endif
				if (slr_enabled && name != NULL &&
						strcmp(name, slr_savepoint_name) == 0)
					released_by_client = true;
				break;
			default:
				elog(ERROR, "RSL: Unexpected transaction kind %d.", stmt->kind);
				break;
		}
	}
	else if (IsA(parsetree, FetchStmt))
	{
		/* do nothing if it's a FETCH */
	}
	else if (slr_enabled && ( IsA(parsetree, DeclareCursorStmt) ||
				IsA(parsetree, PlannedStmt) ) )
	{
		/* The automatic savepoint is required for DECLARE not PLANNED */
		release_add_savepoint = IsA(parsetree, DeclareCursorStmt);

	}
	else if (!IsA(parsetree, ClosePortalStmt))
	{
		/*
		 * release automatic savepoint if any, and create a new one.
		 * We don't check for the planner stage here, since utilities
		 * go straight from parsing to executor without a planner stage.
		 */
		if (slr_enabled && slr_nest_executor_level == 0)
		{
			release_add_savepoint = true;

			/*
			 * Future: if this statement type doesn't really need the automatic
			 * savepoint, add it to the condition above, like ClosePortalStmt.
			 */
			elog(DEBUG1, "RSL: ProcessUtility statement type %d, release and add savepoint.",
					parsetree->type);
		}
	}

	/* Continue the execution of the query */
	slr_nest_executor_level++;

	elog(DEBUG1, "SLR DEBUG: restore ProcessUtility.");
	/* Excecute the utility command, we are not concerned */
	PG_TRY();
	{
		if (prev_ProcessUtility)
			prev_ProcessUtility(SLR_PROCESSUTILITY_ARGS);
		else
			standard_ProcessUtility(SLR_PROCESSUTILITY_ARGS);
		slr_nest_executor_level--;
	}
	PG_CATCH();
	{
		slr_nest_executor_level--;
		PG_RE_THROW();
	}
	PG_END_TRY();

	/*
	 * COMMIT AND CHAIN and ROLLBACK AND CHAIN start a new transaction, which
	 * needs its initial savepoint like one opened with BEGIN.  The current
	 * transaction is only ended, and the new one started, once this command
	 * is completed, so the savepoint can not be created here.  It is created
	 * when the message memory context is reset, before the next message from
	 * the client is read.  The transaction is also only marked as opened
	 * at that time: a deferred trigger fired by the commit can run a query,
	 * which must not create a savepoint.
	 */
	if (chain && MessageContext != NULL)
	{
		MemoryContextCallback *slr_cb;

		slr_cb = MemoryContextAlloc(MessageContext,
									sizeof(MemoryContextCallback));
		slr_cb->arg = NULL;
		slr_cb->func = slr_chain_add_savepoint;
		MemoryContextRegisterResetCallback(MessageContext, slr_cb);
		slr_chain_pending = true;
	}

	/*
	 * A utility command run by a function is not followed by a savepoint,
	 * but what it has done must not be undone when a later statement fails
	 * and the client rolls back to the automatic savepoint.  Ask for a
	 * savepoint at the end of the calling statement, as slr_ExecutorStart()
	 * does for a nested write.  The commands are the ones that get a
	 * savepoint when they are run at top level.
	 */
	if (slr_enabled && slr_nest_executor_level > 0 &&
#if PG_VERSION_NUM >= 90500
		!IN_PARALLEL_WORKER &&
#endif
		!IsA(parsetree, TransactionStmt) &&
		!IsA(parsetree, FetchStmt) &&
		!IsA(parsetree, ClosePortalStmt) &&
		!IsA(parsetree, PlannedStmt))
	{
		elog(DEBUG1, "RSL: ProcessUtility enable slr_defered_save_resowner.");
		slr_defered_save_resowner = true;
	}

	/*
	 * ROLLBACK TO a savepoint of the client has destroyed all the savepoints
	 * defined after it, the automatic savepoint included.  A new one can not
	 * be created here: the subtransaction is only restarted once this command
	 * is finished.  Forget the automatic savepoint instead, so that the next
	 * statement adds one on top of the client's savepoint without a release.
	 * The release would find an automatic savepoint that is older than the
	 * client's savepoint and release both.
	 */
	if (rollback_to_client)
		slr_pending = false;

	/*
	 * The client has released the automatic savepoint.  The next statement
	 * that needs one creates it, without a release.
	 */
	if (released_by_client)
		slr_pending = false;

	/* SPI calls are internal */
	if (dest->mydest == DestSPI
#if PG_VERSION_NUM >= 90500
			|| IN_PARALLEL_WORKER
#endif
			)
	{
		/* do nothing and get out */
		return;
	}

	/*
	 * A command run by a function does not go through SPI when the function
	 * is written in SQL.  Nothing more must be done for it either: the
	 * calling statement is still running, and a savepoint can only be
	 * released or created between two top level statements.  The deferred
	 * flag is left as it is, for the end of the calling statement.
	 */
	if (slr_nest_executor_level > 0)
		return;

	/*
	 * A NOTIFY added by a rule can be followed by other queries of the same
	 * statement.  As in slr_ExecutorEnd(), the savepoint is left for the end
	 * of the statement.
	 */
	if (slr_enabled && slr_nest_executor_level == 0 &&
#if PG_VERSION_NUM >= 100000
			slr_has_more_queries(pstmt)
#else
			slr_has_more_queries(parsetree)
#endif
			)
	{
		elog(DEBUG1, "RSL: ProcessUtility defer the savepoint, the statement has more queries.");
		slr_defered_save_resowner = true;
		return;
	}

	/*
	 * RELEASE and add a SAVEPOINT if we just executed a statement
	 * that should not rollback on failure of future statement failures.
	 *
	 * !XactReadOnly is tested here, after the statement ran, so that the
	 * command that switches the transaction to READ ONLY does not itself
	 * trigger the (re)creation of a savepoint.
	 */
	if (release_add_savepoint && !XactReadOnly)
	{
		elog(DEBUG1, "RSL: ProcessUtility release and add savepoint (slr_nest_executor_level %d, slr_planner_done %d).",
				slr_nest_executor_level, slr_planner_done);
		release_add_savepoint = false;
		/*
		 * save the current resowner, all caches are associated to it, it'll be
		 * restored after the automatic SAVEPOINT will be created
		 */
		slr_save_resowner();
		/* Release an automatic SAVEPOINT if there's one */
		slr_release_savepoint();
		/* And create a new one */
		slr_add_savepoint();
	}
	/* Add an initial SAVEPOINT if we just opened a transaction */
	else if (add_savepoint && !XactReadOnly)
	{
		elog( DEBUG1, "RSL: ProcessUtility add savepoint (slr_nest_executor_level %d, slr_planner_done %d).",
				slr_nest_executor_level, slr_planner_done);

		/*
		 * save the current resowner, all caches are associated to it, it'll be
		 * restored after the automatic SAVEPOINT will be created
		 */
		slr_save_resowner();

		/* make sure the transaction opening has been processed */
		CommitTransactionCommand();
		CommandCounterIncrement();

		/*
		 * and create our savepoint. We don't check for the planner stage here,
		 * since utilities go straight from parsing to executor without a
		 * planner stage.
		 */
		slr_add_savepoint();

		/* reset the flag to be extra safe */
		add_savepoint = false;
	}
	/*
	 * The savepoint has been released for a SET TRANSACTION that has made the
	 * transaction READ ONLY.  No savepoint is needed in a transaction that is
	 * read only from its start, there is nothing to lose.  This one has
	 * written before: without a savepoint, a statement that fails now would
	 * take those writes with it.  Create one.  It is never released, as the
	 * transaction cannot write any more, and it is as READ ONLY as its parent.
	 */
	else if (released_for_set && XactReadOnly && !slr_pending &&
			 TransactionIdIsValid(GetTopTransactionIdIfAny()))
	{
		elog(DEBUG1, "RSL: ProcessUtility add savepoint, the transaction is now read only and has written.");
		slr_save_resowner();
		slr_add_savepoint();
	}
	/*
	 * A nested command asked for a savepoint at the end of this statement.  As
	 * above, nothing must be done when the transaction is now READ ONLY: a
	 * SET TRANSACTION READ ONLY run by a DO block is local to the automatic
	 * savepoint's subtransaction, releasing it would silently bring the
	 * transaction back to READ WRITE.
	 */
	else if (slr_defered_save_resowner && !XactReadOnly)
	{
		elog(DEBUG1, "RSL: ProcessUtility release and add savepoint (slr_nest_executor_level %d, slr_planner_done %d).",
				slr_nest_executor_level, slr_planner_done);

		/*
		 * save the current resowner, all caches are associated to it, it'll be
		 * restored after the automatic SAVEPOINT will be created
		 */
		slr_save_resowner();

		/* Release an automatic SAVEPOINT if there's one */
		slr_release_savepoint();
		/* And create a new one */
		slr_add_savepoint();

	}

	/* reset defered savepoint */
	slr_defered_save_resowner = false;
}

/*
 * Returns true when a top level SET TRANSACTION is going to fail whether the
 * automatic savepoint is released or not.
 *
 * Once the transaction has taken its first snapshot, PostgreSQL refuses to
 * change the isolation level or the deferrable mode and to import a snapshot.
 * Releasing the automatic savepoint for such a command does not help it, and
 * the client can then no longer roll back to it: the failed command would
 * take the whole transaction with it.  The savepoint is kept, the command
 * fails in its subtransaction like any other statement.
 */
static bool
slr_set_transaction_will_fail(VariableSetStmt *stmt)
{
	ListCell   *lc;

	if (!FirstSnapshotSet)
		return false;

	if (strcmp(stmt->name, "TRANSACTION SNAPSHOT") == 0)
		return true;

	foreach(lc, stmt->args)
	{
		DefElem    *item = (DefElem *) lfirst(lc);

		if (strcmp(item->defname, "transaction_deferrable") == 0)
			return true;

		if (strcmp(item->defname, "transaction_isolation") == 0 &&
			item->arg != NULL && IsA(item->arg, A_Const))
		{
			A_Const    *con = (A_Const *) item->arg;
			const char *level = strVal(&con->val);
			int			newlevel;

			if (strcmp(level, "serializable") == 0)
				newlevel = XACT_SERIALIZABLE;
			else if (strcmp(level, "repeatable read") == 0)
				newlevel = XACT_REPEATABLE_READ;
			else if (strcmp(level, "read committed") == 0)
				newlevel = XACT_READ_COMMITTED;
			else
				newlevel = XACT_READ_UNCOMMITTED;

			/* setting the level the transaction already has is accepted */
			if (newlevel != XactIsoLevel)
				return true;
		}
	}

	return false;
}

/*
 * ExecutorStart hook: release automatic savepoint if exists and create a new
 * one.  Be careful though, the planner can spawn multiple level of executors,
 * and we can't interfere with savepoints at that time.  We detect that we
 * passed the planner stage with the planner hook.
 */
static void
slr_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);

#if PG_VERSION_NUM >= 90500
	if IN_PARALLEL_WORKER
		return;
#endif

	/*
	 * Only handle savepoints for top level executor that's not spawned by the
	 * planner for insert/update/delete (writer).
	 * After a SELECT function call that have write statement inside we need to
	 * issue a RELEASE+SAVEPOINT. In this case slr_defered_save_resowner have
	 * been set in nested executor level call at bottom of this function.
	 */
	elog(DEBUG1, "RSL: ExecutorStart (slr_nest_executor_level %d, slr_planner_done %d, operation %d).",
			slr_nest_executor_level, slr_planner_done, queryDesc->operation);

	/*
	 * In a read-only transaction we never create savepoints, so there is no
	 * need to save the resource owner either.  Keeping this gated on the same
	 * !XactReadOnly condition as slr_ExecutorEnd() keeps the save in
	 * slr_ExecutorStart() paired with the create in slr_ExecutorEnd().
	 */
	if (slr_enabled && slr_nest_executor_level == 0 && slr_planner_done
			&& !XactReadOnly)
	{
		elog(DEBUG1, "RSL: ExecutorStart save ResourcesOwner.");
		/*
		* save the resowner, all caches are associated to it, it'll be
		* restored just after we define the SAVEPOINT
		*/
		slr_save_query_resowner(queryDesc);
	}

	/*
	 * if function has write statement we must generate a
	 * release/savepoint after the call to the function.
	 */
	if (slr_enabled && slr_nest_executor_level > 0 && slr_planner_done &&
			slr_enable_writeonly &&
			slr_is_write_query(queryDesc) 
		)
	{
		elog(DEBUG1, "RSL: ExecutorStart enable slr_defered_save_resowner.");
		slr_defered_save_resowner = true;
	}
}

/*
 * Returns true when the query, or the utility command, is one of those that
 * a rule has made of a single statement and it is not the last of them.
 */
static bool
slr_has_more_queries(void *stmt)
{
	if (ActivePortal == NULL || stmt == NULL)
		return false;

	if (list_length(ActivePortal->stmts) < 2)
		return false;

	/* a cursor closed by another statement is not part of this portal */
	if (!list_member_ptr(ActivePortal->stmts, stmt))
		return false;

	return (llast(ActivePortal->stmts) != stmt);
}

/*
 * ExecutorRun hook: we track nesting depth, and RELEASE / SAVEPOINT for top
 * level executor.
 */
static void
slr_ExecutorRun(QueryDesc *queryDesc, ScanDirection direction,
#if PG_VERSION_NUM >= 90600
                 uint64 count
#else
                 long count
#endif
#if PG_VERSION_NUM >= 100000 && PG_VERSION_NUM < 180000
                 , bool execute_once
#endif
	)
{
	elog(DEBUG1, "RSL: ExecutorRun increasing slr_nest_executor_level.");
	slr_nest_executor_level++;

	PG_TRY();
	{
		if (prev_ExecutorRun)
#if PG_VERSION_NUM >= 100000 && PG_VERSION_NUM < 180000
			prev_ExecutorRun(queryDesc, direction, count, execute_once);
#else
			prev_ExecutorRun(queryDesc, direction, count);
#endif
		else
#if PG_VERSION_NUM >= 100000 && PG_VERSION_NUM < 180000
			standard_ExecutorRun(queryDesc, direction, count, execute_once);
#else
			standard_ExecutorRun(queryDesc, direction, count);
#endif
		elog(DEBUG1, "RSL: ExecutorRun decreasing slr_nest_executor_level.");
		slr_nest_executor_level--;
	}
	PG_CATCH();
	{
		elog(DEBUG1, "RSL: ExecutorRun decreasing slr_nest_executor_level.");
		slr_nest_executor_level--;
		PG_RE_THROW();
	}
	PG_END_TRY();
}

/*
 * ExecutorFinish hook: all we need do is track nesting depth
 */
static void
slr_ExecutorFinish(QueryDesc *queryDesc)
{

	elog(DEBUG1, "RSL: ExecutorFinish increasing slr_nest_executor_level.");
	slr_nest_executor_level++;

	PG_TRY();
	{
		if (prev_ExecutorFinish)
			prev_ExecutorFinish(queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
		slr_nest_executor_level--;
		elog(DEBUG1, "RSL: ExecutorFinish decreasing slr_nest_executor_level.");
	}
	PG_CATCH();
	{
		slr_nest_executor_level--;
		elog(DEBUG1, "RSL: ExecutorFinish decreasing slr_nest_executor_level.");
		PG_RE_THROW();
	}
	PG_END_TRY();
}

/* ExecutorEnd hook: for write statements, release automatic savepoint and
 * create a new one.
 * Be careful though, the planner can spawn multiple level of executors,
 * and we can't interfere with savepoints at that time.  We detect that we
 * passed the planner stage with the planner hook.
 */
static void
slr_ExecutorEnd(QueryDesc *queryDesc)
{
	/*
	 * Only handle automatic savepoints for top level executor that's not
	 * spawned by the planner for write SQL (like slr_ExecutorStart()).
	 */
	elog( DEBUG1, "RSL: ExecutorEnd (slr_nest_executor_level %d, slr_planner_done %d, operation %d).",
			slr_nest_executor_level, slr_planner_done, queryDesc->operation);

	if (
#if PG_VERSION_NUM >= 90500
		!IN_PARALLEL_WORKER &&
#endif
		slr_enabled && slr_nest_executor_level == 0 && slr_planner_done
		&& !XactReadOnly && (
				!slr_enable_writeonly ||
			 	slr_defered_save_resowner ||
			 	slr_is_write_query(queryDesc) 
			 )
		)
	{
		if (slr_has_more_queries(queryDesc->plannedstmt))
		{
			/*
			 * The statement of the client is not finished: a rule has
			 * rewritten it into several queries and this one is not the
			 * last.  A savepoint taken now would keep the work of this
			 * query when a following one fails.  Ask for the savepoint at
			 * the end of the statement.  The resource owner saved by
			 * slr_ExecutorStart() is forgotten with this query, the next
			 * query saves its own.
			 */
			elog(DEBUG1, "RSL: ExecutorEnd defer the savepoint, the statement has more queries.");
			slr_defered_save_resowner = true;
		}
		else
		{
			SlrSavedOwner *saved = slr_find_saved_owner(queryDesc);

			/*
			 * Use what slr_ExecutorStart() saved for this query.  There is
			 * nothing saved when the conditions were not met at that time,
			 * for example when the extension has been enabled by the query
			 * itself: no savepoint is created then.  Neither when the
			 * transaction is over, a portal can be dropped by COMMIT or
			 * ROLLBACK.
			 */
			if (saved != NULL && slr_xact_opened)
			{
				oldresowner = saved->resowner;
				slrPortalContext = saved->portalContext;

				/* Release an automatic SAVEPOINT if there's one */
				slr_release_savepoint();
				/* And create a new one */
				slr_add_savepoint();
			}

			slr_defered_save_resowner = false;
		}
	}

	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
}

/*
 * This function set the current resowner to the one that has been created by
 * DefineSavepoint(), after it has been overriden by slr_save_resowner')
 */
void
slr_restore_resowner(void)
{
	Assert(slr_nest_executor_level == 0);

	if (slr_enabled && slr_xact_opened && newresowner != NULL)
	{
		CurrentResourceOwner = newresowner;
		newresowner = NULL;

		elog(DEBUG1, "RSL: restoring Resource owner.");
		slr_log("SAVEPOINT");
	}
}

/*
 * Message memory context callback: create the initial savepoint of a
 * transaction started by COMMIT AND CHAIN or ROLLBACK AND CHAIN.  No portal is
 * running at this point, so there is no resource owner to save and restore.
 */
static void
slr_chain_add_savepoint(void *arg)
{
	MemoryContext oldcontext = CurrentMemoryContext;

	if (!slr_chain_pending)
		return;

	slr_chain_pending = false;

	/* The commit has failed, or the new transaction is already over */
	if (!IsTransactionBlock())
		return;

	slr_xact_opened = true;

	/*
	 * No savepoint when a statement of the same query string has failed or
	 * has defined a savepoint, and in a read only transaction.
	 */
	if (!slr_enabled || slr_pending || XactReadOnly ||
		IsAbortedTransactionBlockState() ||
		GetCurrentTransactionNestLevel() != 1)
		return;

	elog(DEBUG1, "RSL: adding savepoint %s after AND CHAIN.",
		 slr_savepoint_name);

	/* See slr_add_savepoint() about the memory context */
	MemoryContextSwitchTo(CurTransactionContext);

	DefineSavepoint(slr_savepoint_name);
	CommitTransactionCommand();
	CommandCounterIncrement();

	MemoryContextSwitchTo(oldcontext);

	slr_pending = true;

	slr_log("SAVEPOINT");
}

/*
 * Save the current resowner and portal memory context for a top level query,
 * slr_ExecutorEnd() will give them to slr_add_savepoint().
 */
static void
slr_save_query_resowner(QueryDesc *queryDesc)
{
	MemoryContext	cxt;
	SlrSavedOwner  *saved;

	Assert(slr_nest_executor_level == 0);

	if (!slr_enabled || !slr_xact_opened || queryDesc->estate == NULL)
		return;

	cxt = queryDesc->estate->es_query_cxt;

	saved = MemoryContextAlloc(cxt, sizeof(SlrSavedOwner));
	saved->queryDesc = queryDesc;
	saved->resowner = CurrentResourceOwner;
	saved->portalContext = PortalContext;
	saved->next = slr_saved_owners;
	slr_saved_owners = saved;

	saved->cb.arg = saved;
	saved->cb.func = slr_forget_saved_owner;
	MemoryContextRegisterResetCallback(cxt, &saved->cb);

	elog(DEBUG1, "RSL: Saving the Resource owner.");
}

static SlrSavedOwner *
slr_find_saved_owner(QueryDesc *queryDesc)
{
	SlrSavedOwner *saved;

	for (saved = slr_saved_owners; saved != NULL; saved = saved->next)
	{
		if (saved->queryDesc == queryDesc)
			return saved;
	}

	return NULL;
}

/*
 * Memory context callback: the query is gone, at ExecutorEnd or because its
 * portal has been dropped after an error.
 */
static void
slr_forget_saved_owner(void *arg)
{
	SlrSavedOwner **prev = &slr_saved_owners;
	SlrSavedOwner *saved;

	for (saved = slr_saved_owners; saved != NULL; saved = saved->next)
	{
		if (saved == (SlrSavedOwner *) arg)
		{
			*prev = saved->next;
			break;
		}
		prev = &saved->next;
	}
}

/*
 * Memory context callback used when the automatic savepoint has been released
 * without a new one being created (SET TRANSACTION).  PortalRun() has left
 * CurrentResourceOwner pointing to the resource owner of the released
 * savepoint: replace it with the one of the current transaction level.  It is
 * registered on two memory contexts, the first reset does the work.
 */
static void
slr_reset_resowner(void *arg)
{
	if (!slr_released_in_portal)
		return;

	slr_released_in_portal = false;

	if (slr_enabled && slr_xact_opened && CurTransactionResourceOwner != NULL)
	{
		CurrentResourceOwner = CurTransactionResourceOwner;
		elog(DEBUG1, "RSL: resource owner reset after savepoint release.");
	}
}

static void
slr_register_reset_resowner(MemoryContext context)
{
	MemoryContextCallback *slr_cb;

	if (context == NULL)
		return;

	slr_cb = MemoryContextAlloc(context, sizeof(MemoryContextCallback));
	slr_cb->arg = NULL;
	slr_cb->func = slr_reset_resowner;
	MemoryContextRegisterResetCallback(context, slr_cb);
}

/*
 * This function save the current resowner, that'll be overriden by
 * DefineSavepoint)
 */
void
slr_save_resowner(void)
{
	Assert(oldresowner == NULL);
	Assert(slr_nest_executor_level == 0);

	if (slr_enabled && slr_xact_opened)
	{
		oldresowner = CurrentResourceOwner;
		elog(DEBUG1, "RSL: Saving the Resource owner.");
		slrPortalContext = PortalContext;
	}
}

/*
 * This function create a new savepoint.  However, adding a SAVEPOINT will
 * create a new resowner, and we can't let the new resowner at this point,
 * because following query execution will have to clear all entries associated
 * to the former resowner.  Therefore, we backup the new resowner, which will
 * be restored after the cleanup is done.  There's no hook available to do
 * that, so we rely on the current query context (PortalContext) cleanup
 * callback to do this.
 */
void
slr_add_savepoint(void)
{
	Assert(slr_nest_executor_level == 0);

	if (slr_enabled && slr_xact_opened)
	{
		MemoryContextCallback *slr_cb = NULL;
		MemoryContext oldcontext = CurrentMemoryContext;

		elog(DEBUG1, "RSL: adding savepoint %s.", slr_savepoint_name);

		/*
		 * PostgreSQL 18+ snapshots CurrentMemoryContext into the new
		 * subtransaction's priorContext at AtSubStart_Memory() time, and
		 * AtSubCleanup_Memory() switches back to it when the
		 * subtransaction is cleaned up after an abort (error followed by
		 * ROLLBACK TO).  We are called with a per-portal memory context
		 * current, and that portal (and its context) dies at the end of
		 * the current statement -- long before our automatic savepoint's
		 * subtransaction does.  If the subtransaction is later aborted
		 * and cleaned up, core would switch CurrentMemoryContext to the
		 * freed portal context: undefined behavior on any build, and on
		 * --enable-cassert builds it manifests as
		 * Assert(context != CurrentMemoryContext) failing in mcxt.c when
		 * the recycled pointer collides with a context being deleted.
		 *
		 * Create the subtransaction with the (parent's) transaction-
		 * lifetime CurTransactionContext current instead, so that
		 * priorContext refers to a context that is guaranteed to outlive
		 * the subtransaction.  This matches what AtSubCleanup_Memory()
		 * switched to implicitly on PostgreSQL 17 and older
		 * (s->parent->curTransactionContext).  The portal context is
		 * restored below, after the savepoint machinery has run.
		 */
		MemoryContextSwitchTo(CurTransactionContext);

		/* Define savepoint */
		DefineSavepoint(slr_savepoint_name);
		elog(DEBUG1, "RSL: CommitTransactionCommand.");
		CommitTransactionCommand();
		elog(DEBUG1, "RSL: CommandCounterIncrement.");
		CommandCounterIncrement();

		/*
		 * DefineSavepoint()/CommitTransactionCommand() start and commit a
		 * subtransaction, which as a side effect switches
		 * CurrentMemoryContext away from the portal's own context (to
		 * CurTransactionContext).  We must switch it back before returning,
		 * otherwise PortalRunMulti()'s cleanup will later find
		 * portal->portalContext != CurrentMemoryContext and, on a
		 * --enable-cassert build, trip
		 * Assert(portal->portalContext == CurrentMemoryContext) in
		 * pquery.c, crashing the backend.
		 */
		MemoryContextSwitchTo(oldcontext);

		/*
		 * Backup the new resowner, will be restore the end of execution on the
		 * Portal memory context callback
		 */
		newresowner = CurrentResourceOwner;

		/* And restore the one we previously saved */
		if (oldresowner == NULL)
			elog(ERROR, "Automatic savepoint internal error, no resource owner.");
		if (slrPortalContext == NULL)
			elog(ERROR, "Automatic savepoint internal error, no portal context.");

		CurrentResourceOwner = oldresowner;
		oldresowner = NULL;

		/*
		 * Add the callback that will restore the new resowner when the cleanup
		 * will be finished
		 */
		slr_cb = MemoryContextAlloc(slrPortalContext, sizeof(MemoryContextCallback));
		slr_cb->arg = NULL;
		slr_cb->func = (void *) slr_restore_resowner;
		elog(DEBUG1, "RSL: add the callback that will restore the new resowner when the cleanup.");
		MemoryContextRegisterResetCallback(slrPortalContext, slr_cb);
		slrPortalContext = NULL;

		slr_pending = true;
	}
}

/*
 * This function release an automatic SAVEPOINT that
 * has previously been created
 */
void
slr_release_savepoint(void)
{
	Assert(slr_nest_executor_level == 0);

	if (slr_enabled && slr_xact_opened && slr_pending)
	{
		MemoryContext oldcontext = CurrentMemoryContext;
#if PG_VERSION_NUM < 110000
		List       *options = NIL;
		DefElem    *elem = NULL;

		elog(DEBUG1, "RSL: releasing savepoint %s.", slr_savepoint_name);

		elem = makeDefElem("savepoint_name",
				(Node *) makeString(slr_savepoint_name)
#if PG_VERSION_NUM >= 100000
				, -1
#endif
				);

		options = list_make1(elem);

		ReleaseSavepoint(options);
#else
		ReleaseSavepoint(slr_savepoint_name);
#endif
		CommitTransactionCommand();
		CommandCounterIncrement();

		/*
		 * As in slr_add_savepoint(), ReleaseSavepoint()/CommitTransactionCommand()
		 * leaves CurrentMemoryContext pointing at CurTransactionContext
		 * instead of the portal's own context.  Restore it here too: this
		 * function can be called on its own (e.g. right before "SET
		 * TRANSACTION ...") without a following slr_add_savepoint() call to
		 * paper over the drift, so it must not leave CurrentMemoryContext
		 * corrupted itself.
		 */
		MemoryContextSwitchTo(oldcontext);

		slr_pending = false;

		/* Manually log the order if needed */
		slr_log("RELEASE");
	}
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

/*
 * Check that the query does not imply any writes to any tables.
 */
bool
slr_is_write_query(QueryDesc *queryDesc)
{
	ListCell   *l;

	/*
	 * Fail if write permissions are requested in parallel mode for table
	 * (temp or non-temp), otherwise fail for any non-temp table.
	 */
	foreach(l, queryDesc->plannedstmt->rtable)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(l);

		if (rte->rtekind != RTE_RELATION)
			continue;

#if PG_VERSION_NUM < 160000
		if ((rte->requiredPerms & (~ACL_SELECT)) == 0)
			continue;
#else
		/*
		 * An entry without permission information is not a write by itself.
		 * This is the case of the children of an inheritance or partition
		 * parent, the permissions are checked on the parent only.
		 */
		if (rte->perminfoindex == 0)
			continue;
		else
		{
			RTEPermissionInfo *perminfo = localGetRTEPermissionInfo(queryDesc->estate->es_rteperminfos, rte);
			if ((perminfo->requiredPerms & (~ACL_SELECT)) == 0)
				continue;
		}
#endif

		return true;
	}

	return false;
}

static void
disable_differed_slr(ErrorData *edata)
{
	/* Do not ask for automatic savepoint if previous statement has an error */
	if (edata->elevel >= ERROR)
	{
		slr_defered_save_resowner = false;

		/*
		 * If slr_save_resowner() ran for the statement that is now
		 * erroring out (in ExecutorStart, or in ProcessUtility before
		 * executing the utility command), the matching slr_add_savepoint()
		 * that would normally consume and clear oldresowner/slrPortalContext
		 * never gets to run: the executor/utility call never reaches its
		 * normal completion path on error, it just unwinds via PG_CATCH.
		 *
		 * The (sub)transaction state those variables refer to is about to
		 * be torn down by the error abort machinery, so they must not
		 * survive past this point:
		 *
		 * - oldresowner: if left set, the next slr_save_resowner() call
		 *   (for the next statement) trips
		 *   Assert(oldresowner == NULL) on a --enable-cassert build, and
		 *   crashes the backend.
		 *
		 * - slrPortalContext: if left set, it may point at a portal
		 *   context already destroyed by the abort, and a later
		 *   slr_add_savepoint() would allocate into it / register a reset
		 *   callback on freed memory.
		 *
		 * CurrentResourceOwner itself was never modified by
		 * slr_save_resowner() (it only reads it), so there is nothing to
		 * restore here -- simply forgetting the stashed values is
		 * sufficient and correct.
		 */
		oldresowner = NULL;
		slrPortalContext = NULL;
	}

	/* Continue chain to previous hook */
	if (prev_log_hook)
		(*prev_log_hook) (edata);
}

#if PG_VERSION_NUM >= 160000
/*
 * getRTEPermissionInfo
 *              Find RTEPermissionInfo for a given relation in the provided list.
 *
 * This is a simple list_nth() operation, though it's good to have the
 * function for the various sanity checks.
 */
RTEPermissionInfo *
localGetRTEPermissionInfo(List *rteperminfos, RangeTblEntry *rte)
{
	RTEPermissionInfo *perminfo;

	if (rte->perminfoindex == 0 ||
		rte->perminfoindex > list_length(rteperminfos))
		elog(ERROR, "invalid perminfoindex %u in RTE with relid %u",
			 rte->perminfoindex, rte->relid);
	perminfo = list_nth_node(RTEPermissionInfo, rteperminfos,
							 rte->perminfoindex - 1);
	if (perminfo->relid != rte->relid)
		elog(ERROR, "permission info at index %u (with relid=%u) does not match provided RTE (with relid=%u)",
			 rte->perminfoindex, perminfo->relid, rte->relid);

	return perminfo;
}
#endif
