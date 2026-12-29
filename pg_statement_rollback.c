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
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/objectaccess.h"
#include "commands/portalcmds.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/pg_list.h"
#include "optimizer/planner.h"
#include "tcop/pquery.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#if PG_VERSION_NUM < 110000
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
static object_access_hook_type prev_object_access = NULL;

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
static void slr_object_access(ObjectAccessType access, Oid classId,
				Oid objectId, int subId, void *arg);

/* Functions */
void	_PG_init(void);
void	_PG_fini(void);
void    slr_save_resowner(void);
static void slr_restore_resowner(void *arg);
static void slr_message_end(void *arg);
static void slr_register_message_end(void);
static void slr_register_restore(MemoryContext portalContext);
void    slr_add_savepoint(void);
void    slr_release_savepoint(void);
static bool slr_savepoint_allowed(void);
static bool slr_savepoint_on_top(void);
static bool slr_nothing_to_lose(void);
static bool slr_has_written(void);
static bool slr_set_requires_release(VariableSetStmt *stmt);
static void slr_forget_levels(int level);
static void slr_push_level(int level);
static void slr_define_savepoint(void);
static void slr_check_savepoint(void);
static bool slr_is_unnamed_portal(void);
static void slr_defer_savepoint(void);
static void slr_defered_savepoint(void);
static void slr_log(const char *kind);
static void slr_chain_add_savepoint(void);
static void slr_check_chain(void);
static void slr_xact_callback(XactEvent event, void *arg);
bool slr_is_write_query(QueryDesc *queryDesc);
static bool slr_has_more_queries(void *stmt);

#if PG_VERSION_NUM >= 160000
RTEPermissionInfo *localGetRTEPermissionInfo(List *rteperminfos, RangeTblEntry *rte);
#endif

/* Global variables for automatic savepoint */
static char    *slr_savepoint_name = NULL;
static bool    slr_enabled        = true;
static bool    slr_xact_opened    = false;
static bool    slr_defered_save_resowner = false; /* has defered savepoint */
static bool    slr_enable_writeonly = true; /* create savepoint only on write command
					tag (INSERT/DELETE/UPDATE) and DDL */
static int      slr_nest_executor_level = 0;
static bool     slr_planner_done = false;
static int      slr_nest_planner_level = 0;
static ResourceOwner oldresowner = NULL;
static MemoryContext slrPortalContext = NULL;
static bool     slr_chain_pending = false; /* AND CHAIN, savepoint to create */
static bool     slr_chain_ended = false; /* and the transaction has ended */
static bool     slr_restore_pending = false; /* must CurrentResourceOwner be
					restored at end of the statement? */
static bool     slr_log_pending = false; /* and SAVEPOINT be logged? */
static bool     slr_message_cb = false; /* is slr_message_end() registered? */
static bool     slr_check_pending = false; /* must slr_message_end() create a
					savepoint if there's none on top? */

/*
 * Nesting levels of the subtransactions opened by an automatic savepoint, in
 * ascending order.  The other ones are the savepoints of the client.
 */
typedef struct SlrLevel
{
	int			level;		/* nesting level of the subtransaction */
	bool		readonly;	/* was the transaction READ ONLY at that time? */
} SlrLevel;

static SlrLevel *slr_levels = NULL;
static int      slr_nlevels = 0;
static int      slr_maxlevels = 0;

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
	bool			done;	/* savepoint already created, see slr_message_end() */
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

/* Keep track that the planner stage is fully terminated */
static PlannedStmt*
slr_planner(SLR_PLANNERHOOK_PROTO)
{
	PlannedStmt *stmt = NULL;

	slr_check_chain();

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
	bool client_savepoint = false;
	bool same_name = false;
	bool release = false;
	bool chain = false;
	bool xact_begin = false;
	bool rollback_to = false;

	slr_check_chain();

	/*
	 * Generic detection of dumps (and, more generally, of read-only work)
	 * instead of matching application_name against "pg_dump"/"pg_dumpbinary".
	 *
	 * Statement-level rollback is meaningless in a read-only transaction:
	 * there is no DML whose effects could ever need to be preserved across a
	 * later statement failure.  We therefore stop creating automatic
	 * savepoints as soon as the transaction is read-only (XactReadOnly), unless
	 * it has already written something, see slr_nothing_to_lose().  This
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
	 * automatic savepoint right before such a command runs; the read-only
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
	if (IsA(parsetree, VariableSetStmt) && dest->mydest != DestSPI &&
		ActivePortal != NULL &&
		slr_savepoint_allowed() && slr_savepoint_on_top())
	{
		VariableSetStmt *setstmt = (VariableSetStmt *) parsetree;

		/*
		 * The characteristics of the transaction can also be set through the
		 * corresponding GUC.  The isolation level can't be changed inside a
		 * subtransaction, and READ ONLY would only apply to the one of the
		 * automatic savepoint: a ROLLBACK TO it, or its release by the client,
		 * would silently bring the transaction back to READ WRITE.
		 */
		if (slr_set_requires_release(setstmt))
		{
			ResourceOwner subxactowner = CurTransactionResourceOwner;
			ResourceOwner portalowner = CurrentResourceOwner;

			elog(DEBUG1, "RSL: releasing automatic savepoint before SET %s.",
					setstmt->name);
			slr_release_savepoint();

			/*
			 * The release above has deleted the resource owner of the
			 * automatic savepoint, and PortalRun() saved a pointer to it
			 * when it started this statement: it puts that pointer back
			 * in CurrentResourceOwner once the statement is done.  Here no
			 * savepoint is created afterwards, so ask for the restore, see
			 * slr_register_restore().
			 *
			 * The statement itself keeps running with the resource owner
			 * of its portal, which the release has moved under the
			 * enclosing transaction.
			 */
			if (portalowner != subxactowner)
				CurrentResourceOwner = portalowner;

			slr_register_restore(PortalContext);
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
				slr_forget_levels(0);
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

				/*
				 * mark the transaction as opened in all cases, but only once
				 * the command has succeeded.  For example the isolation level
				 * can be refused and there's no transaction in this case.
				 */
				xact_begin = true;
				break;
			case TRANS_STMT_COMMIT_PREPARED:
			case TRANS_STMT_ROLLBACK_PREPARED:
				/*
				 * Not allowed in a transaction block.  If there's one it is
				 * still opened after the error.
				 */
				break;
			case TRANS_STMT_COMMIT:
			case TRANS_STMT_ROLLBACK:
				elog(DEBUG1, "RSL: mark the transaction as closed with ROLLBACK.");
				slr_xact_opened = false;
				/* any existing SAVEPOINT will automatically be released */
				slr_forget_levels(0);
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
				* ROLLBACK TO is noted here too, see below after the
				* execution of the command.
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
				same_name = (name != NULL &&
								strcmp(name, slr_savepoint_name) == 0);
				if (stmt->kind == TRANS_STMT_SAVEPOINT)
				{
					client_savepoint = true;
					if (slr_enabled && name != NULL && !same_name)
						add_savepoint = true;
				}
				else if (slr_enabled)
					rollback_to = true;
				break;
			case TRANS_STMT_RELEASE:
				/*
				 * The automatic savepoint created after the savepoint of the
				 * client is released with it.  The one that is now on top is
				 * older than the changes done since the client's savepoint, a
				 * ROLLBACK TO it would discard them: replace it.
				 *
				 * If the client releases the automatic savepoint itself, the
				 * next statement that needs one will create it, unless there's
				 * an older one with the same consequences.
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
				same_name = (name != NULL &&
								strcmp(name, slr_savepoint_name) == 0);
				if (slr_enabled)
				{
					release = true;
					add_savepoint = true;
				}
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

	if (xact_begin)
	{
		elog(DEBUG1, "RSL: mark the transaction as opened with BEGIN/START.");
		slr_xact_opened = true;
	}

	/*
	 * COMMIT AND CHAIN and ROLLBACK AND CHAIN start a new transaction, which
	 * needs its initial savepoint like one opened with BEGIN.  The current
	 * transaction is only ended, and the new one started, once this command
	 * is completed, so the savepoint can not be created here.  It is created
	 * when the message memory context is reset, before the next message from
	 * the client is read, or by the next statement if the client has sent
	 * several ones in the same query string.  The transaction is only marked
	 * as opened once the current one has ended, see slr_check_chain(): a
	 * deferred trigger fired by the commit can run a query, which must not
	 * create a savepoint.
	 */
	if (chain && MessageContext != NULL)
	{
		slr_register_message_end();
		slr_chain_pending = true;
		slr_chain_ended = false;
	}

	/*
	 * A utility command run by a function is not followed by a savepoint,
	 * but what it has done must not be undone when a later statement fails
	 * and the client rolls back to the automatic savepoint.  Ask for a
	 * savepoint at the end of the calling statement, as slr_ExecutorStart()
	 * does for a nested write.  The commands are the ones that get a
	 * savepoint when they are run at top level.
	 */
	if (slr_enabled && (slr_nest_executor_level > 0 || ActivePortal == NULL) &&
#if PG_VERSION_NUM >= 90500
		!IN_PARALLEL_WORKER &&
#endif
		!IsA(parsetree, TransactionStmt) &&
		!IsA(parsetree, FetchStmt) &&
		!IsA(parsetree, ClosePortalStmt) &&
		!IsA(parsetree, PlannedStmt))
	{
		elog(DEBUG1, "RSL: ProcessUtility enable slr_defered_save_resowner.");
		slr_defer_savepoint();
	}

	/*
	 * ROLLBACK TO a savepoint of the client destroys all the savepoints
	 * defined after it, the automatic savepoint included.  A new one can not
	 * be created here: the subtransaction is only restarted once this command
	 * is finished.  This is done before the next message of the client.
	 */
	if (rollback_to && slr_nest_executor_level == 0)
	{
		slr_check_pending = true;
		slr_register_message_end();
	}

	/*
	 * Even if the extension is disabled, remember that this level is used by
	 * a savepoint of the client.  If it has the name of the automatic one it is
	 * handled as such.
	 */
	if (client_savepoint)
	{
		slr_forget_levels(GetCurrentTransactionNestLevel());
		if (same_name)
			slr_push_level(GetCurrentTransactionNestLevel());
	}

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
	 *
	 * Without active portal the function has been called by the client with a
	 * function call message, or it checks a parameter in a Bind message.
	 */
	if (slr_nest_executor_level > 0 || ActivePortal == NULL)
		return;

	/* See slr_is_unnamed_portal(), the savepoint is created a bit later */
	if (!slr_is_unnamed_portal())
	{
		if (release_add_savepoint || add_savepoint)
			slr_defer_savepoint();
		return;
	}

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
		slr_defer_savepoint();
		return;
	}

	/*
	 * RELEASE and add a SAVEPOINT if we just executed a statement
	 * that should not rollback on failure of future statement failures.
	 *
	 * READ ONLY is tested here, after the statement ran, so that the
	 * command that switches the transaction to READ ONLY does not itself
	 * trigger the (re)creation of a savepoint.
	 */
	if (release_add_savepoint && !slr_nothing_to_lose())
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
	/* Add a SAVEPOINT after a BEGIN, or a SAVEPOINT or RELEASE of the client */
	else if (add_savepoint && !slr_nothing_to_lose() && slr_savepoint_allowed())
	{
		elog( DEBUG1, "RSL: ProcessUtility add savepoint (slr_nest_executor_level %d, slr_planner_done %d).",
				slr_nest_executor_level, slr_planner_done);

		/*
		 * save the current resowner, all caches are associated to it, it'll be
		 * restored after the automatic SAVEPOINT will be created
		 */
		slr_save_resowner();

		/* make sure the transaction command has been processed */
		CommitTransactionCommand();
		CommandCounterIncrement();

		/*
		 * and create our savepoint. We don't check for the planner stage here,
		 * since utilities go straight from parsing to executor without a
		 * planner stage.
		 */
		if (!release)
			slr_add_savepoint();
		else
		{
			bool	on_top = slr_savepoint_on_top();

			if (on_top)
				slr_release_savepoint();
			if (on_top || !same_name || slr_nlevels > 0)
				slr_add_savepoint();
			else
			{
				/* no savepoint is created, just repair the resowner */
				CurrentResourceOwner = oldresowner;
				oldresowner = NULL;
				slr_register_restore(slrPortalContext);
				slrPortalContext = NULL;
			}
		}

		/* reset the flag to be extra safe */
		add_savepoint = false;
	}
	/*
	 * A nested command asked for a savepoint at the end of this statement.  Not
	 * for a transaction command, a ROLLBACK TO is not processed yet at this
	 * point.
	 */
	else if (slr_defered_save_resowner && !slr_nothing_to_lose() &&
			!IsA(parsetree, TransactionStmt))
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
 * ExecutorStart hook: release automatic savepoint if exists and create a new
 * one.  Be careful though, the planner can spawn multiple level of executors,
 * and we can't interfere with savepoints at that time.  We detect that we
 * passed the planner stage with the planner hook.
 */
static void
slr_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	/*
	 * Functions can be executed at this stage, by the pruning of partitions for
	 * example.  Their queries must not be seen as top level statements.
	 */
	slr_nest_executor_level++;

	PG_TRY();
	{
		if (prev_ExecutorStart)
			prev_ExecutorStart(queryDesc, eflags);
		else
			standard_ExecutorStart(queryDesc, eflags);
		slr_nest_executor_level--;
	}
	PG_CATCH();
	{
		slr_nest_executor_level--;
		PG_RE_THROW();
	}
	PG_END_TRY();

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
	 * read-only condition as slr_ExecutorEnd() keeps the save in
	 * slr_ExecutorStart() paired with the create in slr_ExecutorEnd().
	 */
	if (slr_enabled && slr_nest_executor_level == 0 && slr_planner_done
			&& !slr_nothing_to_lose() && slr_is_unnamed_portal())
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
		slr_defer_savepoint();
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

	/*
	 * With the extended query protocol slr_ExecutorEnd() is only called when a
	 * later message drops the portal of a SELECT.  If this message fails before
	 * that, a statement that can not be parsed for example, the writes done by
	 * a function and the row locks would be lost.  Have the savepoint created
	 * by slr_message_end() if this is not done before.
	 */
	if (slr_nest_executor_level == 0 && slr_planner_done &&
#if PG_VERSION_NUM >= 90500
		!IN_PARALLEL_WORKER &&
#endif
		slr_enabled && slr_xact_opened && !slr_nothing_to_lose())
	{
		if (slr_defered_save_resowner || !slr_enable_writeonly ||
			slr_is_write_query(queryDesc) || slr_has_written())
		{
			SlrSavedOwner *saved = slr_find_saved_owner(queryDesc);

			if (saved != NULL)
				saved->done = false;
			slr_defer_savepoint();
		}
	}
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
		&& !slr_nothing_to_lose() && (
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
			slr_defer_savepoint();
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
			 * ROLLBACK, or when it is aborted, a suspended portal can still
			 * be closed by the client.
			 */
			if (saved != NULL && !saved->done && slr_savepoint_allowed())
			{
				oldresowner = saved->resowner;
				slrPortalContext = saved->portalContext;

				/* Release an automatic SAVEPOINT if there's one */
				slr_release_savepoint();
				/* And create a new one */
				slr_add_savepoint();

				slr_defered_save_resowner = false;
			}
		}
	}

	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
}

/*
 * Creating or releasing a savepoint changes the current resource owner, and it
 * deletes the one of the released savepoint.  The end of the statement must be
 * executed with the former one, and PortalRun() puts back the one it has saved
 * when it returns, which may not exist anymore.  Ask for the restore of the
 * resource owner of the current (sub)transaction once all of that is done.
 *
 * There's no hook to do that so we rely on two memory context callbacks, the
 * first one to be called does the work:
 *
 * - the portal memory context, deleted at the end of the statement with the
 *   simple query protocol.
 * - the message memory context, reset before the next message of the client is
 *   read.  With the extended query protocol the portal is still there when the
 *   next message is processed, and until the client closes it if it is named.
 */
static void
slr_register_restore(MemoryContext portalContext)
{
	if (portalContext != NULL)
	{
		MemoryContextCallback *slr_cb;

		slr_cb = MemoryContextAlloc(portalContext, sizeof(MemoryContextCallback));
		slr_cb->arg = NULL;
		slr_cb->func = slr_restore_resowner;
		MemoryContextRegisterResetCallback(portalContext, slr_cb);
	}

	slr_register_message_end();
	slr_restore_pending = true;
}

/*
 * The resource owner is not saved anywhere, it could have been deleted since:
 * always take the one of the current (sub)transaction.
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
	{
		CurrentResourceOwner = CurTransactionResourceOwner;
		elog(DEBUG1, "RSL: restoring Resource owner.");
	}

	if (log && slr_enabled && slr_xact_opened)
		slr_log("SAVEPOINT");
}

/* Have slr_message_end() called before the next message of the client is read */
static void
slr_register_message_end(void)
{
	MemoryContextCallback *slr_cb;

	if (MessageContext == NULL || slr_message_cb)
		return;

	slr_cb = MemoryContextAlloc(MessageContext, sizeof(MemoryContextCallback));
	slr_cb->arg = NULL;
	slr_cb->func = slr_message_end;
	MemoryContextRegisterResetCallback(MessageContext, slr_cb);
	slr_message_cb = true;
}

/* Message memory context callback, no portal is running at this point */
static void
slr_message_end(void *arg)
{
	slr_message_cb = false;

	/*
	 * Only set between two calls of the same hook, this is just to not keep
	 * them if an error has been raised in the meantime.
	 */
	oldresowner = NULL;
	slrPortalContext = NULL;

	slr_restore_resowner(NULL);
	slr_chain_add_savepoint();
	slr_defered_savepoint();
	slr_check_savepoint();
}

/*
 * The savepoint can only be created by the hooks at the end of a statement sent
 * by the client.  A query executed by a function is also seen at the nesting
 * level 0 when the function is not called by a query: function call message, or
 * constraint of a domain checked on a parameter by the Bind message.  Changing
 * the subtransaction there would corrupt the state of the function and crash
 * the backend.
 *
 * The statements of the simple query protocol always use the unnamed portal and
 * the cursors of the functions never do.  The other portals can't be told from
 * a cursor by their name, their savepoint is created by slr_message_end().
 */
static bool
slr_is_unnamed_portal(void)
{
	return (ActivePortal != NULL && PortalContext != NULL &&
			ActivePortal->name[0] == '\0');
}

/*
 * Ask for a savepoint at the end of the statement, or before the next message
 * of the client is read at the latest.
 *
 * This is the only place where the flag is set, so that a request never outlives
 * the message of the client.  When the statement fails the request must not be
 * handled by the ROLLBACK TO that follows, in the middle of its own rollback:
 * the rest of the message is always skipped after an error, and slr_message_end()
 * drops the request because the transaction is aborted.  This doesn't depend on
 * emit_log_hook, which is not called for the messages that are not sent to the
 * server log, see log_min_messages.
 */
static void
slr_defer_savepoint(void)
{
	slr_defered_save_resowner = true;
	slr_register_message_end();
}

/* Called by slr_message_end() to create a savepoint that is still expected */
static void
slr_defered_savepoint(void)
{
	SlrSavedOwner *saved;

	if (!slr_defered_save_resowner && !slr_has_written())
		return;

	slr_defered_save_resowner = false;

	if (!slr_savepoint_allowed() || slr_nothing_to_lose())
		return;

	slr_release_savepoint();
	slr_define_savepoint();
	slr_log("SAVEPOINT");

	/* Nothing more to do when the portals already executed are dropped */
	for (saved = slr_saved_owners; saved != NULL; saved = saved->next)
		saved->done = true;
}

static void
slr_xact_callback(XactEvent event, void *arg)
{
	/* Deferred triggers have already been executed at this point */
	if (slr_chain_pending &&
			(event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT))
		slr_chain_ended = true;
}

/*
 * Mark as opened the transaction started by COMMIT or ROLLBACK AND CHAIN, before
 * the execution of the statement that follows in the same query string.
 */
static void
slr_check_chain(void)
{
	if (!slr_chain_ended)
		return;

	slr_chain_ended = false;
	slr_xact_opened = IsTransactionBlock();
}

/*
 * Called by slr_message_end() to create the initial savepoint of a
 * transaction started by COMMIT AND CHAIN or ROLLBACK AND CHAIN.  No portal is
 * running at this point, so there is no resource owner to save and restore.
 */
static void
slr_chain_add_savepoint(void)
{
	if (!slr_chain_pending)
		return;

	slr_chain_pending = false;
	slr_chain_ended = false;

	/* The commit has failed, or the new transaction is already over */
	if (!IsTransactionBlock())
		return;

	slr_xact_opened = true;

	/*
	 * No savepoint when a statement of the same query string has failed or
	 * has defined a savepoint, and in a read only transaction.
	 */
	if (!slr_enabled || slr_nothing_to_lose() ||
		IsAbortedTransactionBlockState() ||
		GetCurrentTransactionNestLevel() != 1)
		return;

	elog(DEBUG1, "RSL: adding savepoint %s after AND CHAIN.",
		 slr_savepoint_name);

	slr_define_savepoint();
	slr_log("SAVEPOINT");
}

/*
 * Called by slr_message_end() after a ROLLBACK TO, to create an automatic
 * savepoint above the savepoint of the client.  Without it, if the next
 * statement fails, a ROLLBACK TO the automatic savepoint would go back to an
 * older one and destroy the savepoint of the client.
 */
static void
slr_check_savepoint(void)
{
	if (!slr_check_pending)
		return;

	slr_check_pending = false;

	if (!slr_savepoint_allowed() || slr_nothing_to_lose() ||
		slr_savepoint_on_top())
		return;

	slr_define_savepoint();
	slr_log("SAVEPOINT");
}

/* Forget the automatic savepoints at the given nesting level and above */
static void
slr_forget_levels(int level)
{
	while (slr_nlevels > 0 && slr_levels[slr_nlevels - 1].level >= level)
		slr_nlevels--;
}

/* Remember that this nesting level has been opened by an automatic savepoint */
static void
slr_push_level(int level)
{
	slr_forget_levels(level);

	if (slr_nlevels == slr_maxlevels)
	{
		int		newmax = (slr_maxlevels == 0) ? 16 : slr_maxlevels * 2;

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

/*
 * There's no need of a savepoint in a READ ONLY transaction, unless it has
 * written something before to become READ ONLY.  This is also the case after a
 * write to a temporary table.
 */
static bool
slr_nothing_to_lose(void)
{
	return (XactReadOnly && !TransactionIdIsValid(GetTopTransactionIdIfAny()));
}

/*
 * Has something been written since the creation of the automatic savepoint?
 *
 * The functions written in C can write without any call to the executor or to
 * ProcessUtility, the large object ones for example.  But a write can't be done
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
 * object_access hook: detect the functions that the client calls directly with
 * a function call message (fastpath), this is what the large object API of the
 * drivers does.  No other hook is called when they are written in C.  Have
 * slr_message_end() called after the execution to look at what they have done.
 */
static void
slr_object_access(ObjectAccessType access, Oid classId, Oid objectId,
				int subId, void *arg)
{
	if (prev_object_access)
		prev_object_access(access, classId, objectId, subId, arg);

	if (access == OAT_FUNCTION_EXECUTE && ActivePortal == NULL &&
		slr_nest_executor_level == 0 && slr_enabled && slr_xact_opened)
		slr_register_message_end();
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
 * Is the current subtransaction an automatic savepoint?  If this is not the
 * case it must not be released: ReleaseSavepoint() would search for an older
 * one and release it with all the savepoints that the client has created since.
 */
static bool
slr_savepoint_on_top(void)
{
	int		level = GetCurrentTransactionNestLevel();

	/* Levels above have been closed by a RELEASE or a ROLLBACK TO */
	slr_forget_levels(level + 1);

	return (slr_nlevels > 0 && slr_levels[slr_nlevels - 1].level == level);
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
	saved->done = false;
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
 * Automatic savepoints can only be used by a top level statement of a valid
 * transaction block.  PostgreSQL terminates the session with a FATAL error if a
 * savepoint is defined or released in any other state.
 */
static bool
slr_savepoint_allowed(void)
{
	return (slr_enabled && slr_xact_opened && slr_nest_executor_level == 0 &&
			IsTransactionBlock() && !IsAbortedTransactionBlockState());
}

/*
 * Open the subtransaction of an automatic savepoint.  The caller is responsible
 * for the resource owner.
 */
static void
slr_define_savepoint(void)
{
	MemoryContext oldcontext = CurrentMemoryContext;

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

	slr_push_level(GetCurrentTransactionNestLevel());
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

	if (slr_savepoint_allowed())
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
 * to the former resowner.  Therefore, the new resowner will be restored after
 * the cleanup is done, see slr_register_restore().
 */
void
slr_add_savepoint(void)
{
	Assert(slr_nest_executor_level == 0);

	if (slr_savepoint_allowed())
	{
		elog(DEBUG1, "RSL: adding savepoint %s.", slr_savepoint_name);

		slr_define_savepoint();

		/* Put back the resowner we previously saved until the end */
		if (oldresowner == NULL)
			elog(ERROR, "Automatic savepoint internal error, no resource owner.");
		if (slrPortalContext == NULL)
			elog(ERROR, "Automatic savepoint internal error, no portal context.");

		CurrentResourceOwner = oldresowner;
		oldresowner = NULL;

		/* Restore the new resowner when the cleanup will be finished */
		slr_log_pending = true;
		slr_register_restore(slrPortalContext);
		slrPortalContext = NULL;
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

	if (slr_savepoint_allowed() && slr_savepoint_on_top())
	{
		MemoryContext oldcontext = CurrentMemoryContext;
#if PG_VERSION_NUM < 110000
		List       *options = NIL;
		DefElem    *elem = NULL;
#endif

		/*
		 * A SET TRANSACTION READ ONLY executed by a function or a DO block is
		 * local to the subtransaction of the automatic savepoint.  Releasing it
		 * would silently bring the transaction back to READ WRITE, so keep it,
		 * the new savepoint is created above.
		 */
		if (XactReadOnly && !slr_levels[slr_nlevels - 1].readonly)
			return;

#if PG_VERSION_NUM < 110000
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

		slr_nlevels--;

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
