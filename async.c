/*
 * Copyright (C) 2014 OpenSIPS Solutions
 *
 * This file is part of opensips, a free SIP server.
 *
 * opensips is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 2 of the License, or
 * (at your option) any later version.
 *
 * opensips is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301, USA.
 *
 *
 * history:
 * ---------
 *  2014-10-15  created (bogdan)
 */

#include "mem/shm_mem.h"
#include "dprint.h"
#include "reactor_defs.h"
#include "async.h"
#include "route.h"
#include "action.h"
#include "sr_module.h"
#include "profiling.h"

int async_status = ASYNC_NO_IO;

extern int return_code; /* from action.c, return code */


/* start/resume functions used for script async ops */
async_script_start_function  *async_script_start_f  = NULL;
async_script_resume_function *async_script_resume_f = NULL;

/* start function used for async_group() */
async_group_start_function *async_group_start_f = NULL;


/* async context used by Launch Async operation */
typedef struct _async_launch_ctx {
	/* generic async context - MUST BE FIRST */
	async_ctx  async;
	/* ref to the report script route (NULL if none) */
	struct script_route_ref *report_route;
	str report_route_param;
} async_launch_ctx;



/************* Functions related to ASYNC via script functions ***************/

int register_async_script_handlers(async_script_start_function *f1,
											async_script_resume_function *f2)
{
	if (async_script_start_f) {
		LM_ERR("aync script handlers already registered\n");
		return -1;
	}

	async_script_start_f = f1;
	async_script_resume_f = f2;

	return 0;
}


int register_async_group_handler(async_group_start_function *f)
{
	if (async_group_start_f) {
		LM_ERR("async group handler already registered\n");
		return -1;
	}

	async_group_start_f = f;

	return 0;
}


/* Async functions which need special care when running in parallel with others,
 * on behalf of the same SIP message. The functions with the same (non-zero)
 * @excl id cannot be used together in the same group, not even with
 * themselves. If a @reason is set, the function cannot be used at all.
 * @ok_rc is a negative return code which is not a failure */
static const struct {
	const char *name;
	int excl;
	const char *reason;
	int ok_rc;
} async_group_rules[] = {
	/* both change the SDP of the message */
	{"rtpengine_offer",     1, NULL, 0},
	{"rtpengine_answer",    1, NULL, 0},
	/* a single reply is kept per message */
	{"cgrates_auth",        2, NULL, 0},
	{"cgrates_cmd",         2, NULL, 0},
	/* the query was successful, but there are no rows to return, which is
	 * always the case for INSERT, UPDATE, etc */
	{"sql_query",           0, NULL, -2},
	{"sql_query_one",       0, NULL, -2},
	/* the result is kept per process, until the next search overwrites it */
	{"ldap_search",         0, "its result may be overwritten by other calls",
		0},
	{"aka_www_challenge",   0, "it sends the SIP reply by itself", 0},
	{"aka_proxy_challenge", 0, "it sends the SIP reply by itself", 0},
};
#define ASYNC_GROUP_RULES_NO \
	(sizeof(async_group_rules)/sizeof(async_group_rules[0]))

static int async_group_rule_idx(const char *name)
{
	int i;

	for (i = 0; i < (int)ASYNC_GROUP_RULES_NO; i++)
		if (strcasecmp(async_group_rules[i].name, name) == 0)
			return i;

	return -1;
}


int async_group_is_failure(const char *name, int rc)
{
	int i;

	if (rc >= 0)
		return 0;

	i = async_group_rule_idx(name);

	return i < 0 || async_group_rules[i].ok_rc != rc;
}


/* Regular functions which only set something for the next async function, so
 * they have to be placed right before it, inside the group; @prefix is the one
 * of the functions they are for */
static const struct {
	const char *name;
	const char *prefix;
} async_group_setups[] = {
	{"rest_append_hf",       "rest_"},
	{"rest_init_client_tls", "rest_"},
};
#define ASYNC_GROUP_SETUPS_NO \
	(sizeof(async_group_setups)/sizeof(async_group_setups[0]))

static int async_group_setup_idx(const char *name)
{
	int i;

	for (i = 0; i < (int)ASYNC_GROUP_SETUPS_NO; i++)
		if (strcasecmp(async_group_setups[i].name, name) == 0)
			return i;

	return -1;
}


int async_group_is_setup(const char *name)
{
	return async_group_setup_idx(name) >= 0;
}


/* checks if a string holding a list of output variables has only AVPs */
static int has_only_avps(const char *s)
{
	for (s = strchr(s, PV_MARKER); s; s = strchr(s, PV_MARKER)) {
		s++;
		if (*s == '(')
			s++;
		if (strncmp(s, "avp(", 4) != 0)
			return 0;
	}

	return 1;
}


int async_group_check(struct action *cmds, str *reason)
{
	static char buf[256];
	const acmd_export_t *acmd, *other;
	const struct cmd_param *param;
	const char *setup, *prefix;
	struct action *a, *b;
	int i, ra, rb;

	reason->s = buf;

	for (a = cmds; a; a = a->next) {
		if (a->type != AMODULE_T) {
			/* everything up to the next async function has to be for it */
			setup = ((const cmd_export_t *)a->elem[0].u.data_const)->name;
			prefix = async_group_setups[async_group_setup_idx(setup)].prefix;
			for (b = a->next; b && b->type != AMODULE_T; b = b->next);
			if (!b || strncmp(prefix, ((const acmd_export_t *)
			b->elem[0].u.data_const)->name, strlen(prefix)) != 0) {
				reason->len = snprintf(buf, sizeof buf, "function <%s> has to "
					"be placed before the <%s...> function it is for, inside "
					"the async_group()", setup, prefix);
				goto error;
			}
			continue;
		}

		acmd = (const acmd_export_t *)a->elem[0].u.data_const;

		ra = async_group_rule_idx(acmd->name);
		if (ra >= 0 && async_group_rules[ra].reason) {
			reason->len = snprintf(buf, sizeof buf, "function <%s> cannot be "
				"used in async_group(): %s", acmd->name,
				async_group_rules[ra].reason);
			goto error;
		}

		for (b = cmds; ra >= 0 && async_group_rules[ra].excl && b != a;
		b = b->next) {
			if (b->type != AMODULE_T)
				continue;
			other = (const acmd_export_t *)b->elem[0].u.data_const;
			rb = async_group_rule_idx(other->name);
			if (rb >= 0 &&
			async_group_rules[ra].excl == async_group_rules[rb].excl) {
				reason->len = snprintf(buf, sizeof buf, "functions <%s> and "
					"<%s> cannot be used in the same async_group()",
					other->name, acmd->name);
				goto error;
			}
		}

		/* the results are collected while the worker handles other traffic
		 * too, so only the AVPs, kept by the transaction, are reliable */
		for (param = acmd->params, i = 1; param->flags; param++, i++) {
			if ((param->flags & CMD_PARAM_VAR) &&
			a->elem[i].type == SCRIPTVAR_ST &&
			((pv_spec_t *)a->elem[i].u.data)->type != PVT_AVP)
				goto not_avp;

			if ((param->flags & CMD_PARAM_NO_EXPAND) &&
			a->elem[i].type == STR_ST && a->elem[i].u.s.s &&
			!has_only_avps(a->elem[i].u.s.s))
				goto not_avp;
		}
	}

	return 0;

not_avp:
	reason->len = snprintf(buf, sizeof buf, "param %d of function <%s>: only "
		"$avp variables can be used in async_group()", i, acmd->name);
error:
	if (reason->len >= (int)sizeof buf)
		reason->len = sizeof buf - 1;
	return -1;
}


/************* Functions related to internal ASYNC support ***************/

int register_async_fd(int fd, async_resume_fd *f, void *resume_param)
{
	async_ctx *ctx = NULL;

	if ( (ctx=shm_malloc(sizeof(async_ctx)))==NULL) {
		LM_ERR("failed to allocate new async_ctx\n");
		return -1;
	}

	memset(ctx,0,sizeof(async_ctx));

	ASYNC_SET_RESUME_F(ctx, f);
	ctx->resume_param = resume_param;

	/* place the FD + resume function (as param) into reactor */
	if (reactor_add_reader( fd, F_FD_ASYNC, RCT_PRIO_ASYNC, (void*)ctx)<0 ) {
		LM_ERR("failed to add async FD to reactor\n");
		shm_free(ctx);
		return -1;
	}

	return 0;
}


int async_fd_resume(int fd, void *param)
{
	async_ctx *ctx = (async_ctx *)param;
	int ret;

	async_status = ASYNC_DONE; /* assume default status as done */

	profiling_proc_enter( LEVEL_SIP, ctx->resume_f_name, 0);

	/* call the resume function in order to read and handle data */
	ret = ((async_resume_fd*)ctx->resume_f)( fd, ctx->resume_param );
	if (async_status==ASYNC_CONTINUE) {
		/* leave the fd into the reactor*/
		goto done;
	} else if (async_status==ASYNC_CHANGE_FD) {
		if (ret<0) {
			LM_ERR("ASYNC_CHANGE_FD: given file descriptor shall be "
				"positive!\n");
			goto done;
		} else if (ret>0 && ret==fd) {
			/*trying to add the same fd; shall continue*/
			LM_CRIT("You are trying to replace the old fd with the same fd!"
					"Will act as in ASYNC_CONTINUE!\n");
			goto done;
		}

		/* remove the old fd from the reactor */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
		fd=ret;

		/* insert the new fd inside the reactor */
		if (reactor_add_reader(fd,F_FD_ASYNC,RCT_PRIO_ASYNC,(void*)ctx)<0 ) {
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
			do {
				async_status = ASYNC_DONE;
				ret = ((async_resume_fd*)ctx->resume_f)(fd,ctx->resume_param);
				if (async_status == ASYNC_CHANGE_FD)
					fd=ret;
			} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
			goto done;
		} else {

			/* successfully changed fd */
			goto done;
		}
	}

	/* remove from reactor, we are done */
	reactor_del_reader(fd, -1, IO_FD_CLOSING);

done:
	if (async_status == ASYNC_DONE_CLOSE_FD)
		close(fd);

	profiling_proc_exit( LEVEL_SIP, "async-fd resume handler", async_status );

	return 0;
}


/************* Functions related to ASYNC Launch support ***************/

int launch_route_param_get(struct sip_msg *msg, pv_param_t *ip,
		pv_value_t *res, void *params, void *extra)
{
	str *val = (str*)params;

	/* we do accept here only one param with index */
	if (ip->pvn.type!=PV_NAME_INTSTR || ip->pvn.u.isname.type!=0
	|| ip->pvn.u.isname.name.n!=1)
		return pv_get_null(msg, ip, res);

	res->flags = PV_VAL_STR;
	res->rs.s =val->s;
	res->rs.len = val->len;

	return 0;
}


int async_launch_resume(int fd, void *param)
{
	struct sip_msg *req;
	async_launch_ctx *ctx = (async_launch_ctx *)param;
	int bk_rt;

	LM_DBG("resume for a launch job\n");

	req = get_dummy_sip_msg();
	if(req == NULL) {
		LM_ERR("No more memory\n");
		return -1;
	}

	profiling_proc_enter( LEVEL_SIP, ctx->async.resume_f_name, 0);

	async_status = ASYNC_DONE; /* assume default status as done */

	/* call the resume function in order to read and handle data */
	return_code = ((async_resume_module*)(ctx->async.resume_f))
		( fd, req, ctx->async.resume_param );

	if (async_status==ASYNC_CONTINUE) {
		/* do not run the report route, leave the fd into the reactor*/
		goto restore;

	} else if (async_status==ASYNC_DONE_NO_IO) {
		/* don't do any change on the fd, since the module handled everything*/
		goto run_route;

	} else if (async_status==ASYNC_CHANGE_FD) {
		if (return_code<0) {
			LM_ERR("ASYNC_CHANGE_FD: given file descriptor must be "
				"positive!\n");
			goto restore;
		} else if (return_code>0 && return_code==fd) {
			/*trying to add the same fd; shall continue*/
			LM_CRIT("You are trying to replace the old fd with the same fd!"
					"Will act as in ASYNC_CONTINUE!\n");
			goto restore;
		}

		/* remove the old fd from the reactor */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
		fd=return_code;

		/* insert the new fd inside the reactor */
		if (reactor_add_reader(fd, F_LAUNCH_ASYNC, RCT_PRIO_ASYNC,
		(void*)ctx)<0 ) {
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
			do {
				async_status = ASYNC_DONE;
				return_code = ((async_resume_module*)(ctx->async.resume_f))
					(fd, req, ctx->async.resume_param );
				if (async_status == ASYNC_CHANGE_FD)
					fd=return_code;
			} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
			goto run_route;
		} else {

			/* successfully changed fd */
			goto restore;
		}
	}

	/* remove from reactor, we are done */
	reactor_del_reader(fd, -1, IO_FD_CLOSING);

run_route:
	if (async_status == ASYNC_DONE_CLOSE_FD)
		close(fd);

	if (ref_script_route_check_and_update(ctx->report_route)) {
		LM_DBG("runinng report route for a launch job,"
			" route <%s>, param [%.*s]\n",
			ctx->report_route->name.s,
			ctx->report_route_param.len, ctx->report_route_param.s);
		if (ctx->report_route_param.s)
			route_params_push_level(
				sroutes->request[ctx->report_route->idx].name, 
				&ctx->report_route_param, NULL,
				launch_route_param_get);
		swap_route_type( bk_rt, REQUEST_ROUTE);
		run_top_route( sroutes->request[ctx->report_route->idx], req);
		set_route_type( bk_rt );
		if (ctx->report_route_param.s)
			route_params_pop_level();

		/* remove all added AVP */
		reset_avps( );
	}

	/* no need for the context anymore */
	if (ctx->report_route)
		shm_free(ctx->report_route);
	shm_free(ctx);
	LM_DBG("done with a launch job\n");

restore:
	/* clean whatever extra structures were added by script functions */
	release_dummy_sip_msg(req);

	profiling_proc_exit( LEVEL_SIP, "async-fd resume handler", async_status );

	return 0;
}


int async_script_launch(struct sip_msg *msg, struct action* a,
								struct script_route_ref *report_route,
								str *report_route_param, void **params)
{
	struct sip_msg *req;
	struct usr_avp *report_avps = NULL, **bak_avps = NULL;
	async_launch_ctx *ctx;
	int fd = -1;
	int bk_rt;

	/* run the function (the action) and get back from it the FD,
	 * resume function and param */
	if ( a->type!=AMODULE_T || a->elem[0].type!=ACMD_ST ||
	a->elem[0].u.data==NULL ) {
		LM_CRIT("BUG - invalid action for async I/O - it must be"
			" a MODULE_T ACMD_ST \n");
		return -1;
	}

	if ( (ctx=shm_malloc(sizeof(async_launch_ctx) + ( (report_route&&report_route_param)?report_route_param->len:0)))==NULL) {
		LM_ERR("failed to allocate new ctx, forcing sync mode\n");
		return -1;
	}

	memset(ctx,0,sizeof(async_launch_ctx));

	async_status = ASYNC_NO_IO; /*assume defauly status "no IO done" */

	return_code = ((const acmd_export_t*)(a->elem[0].u.data_const))->function(msg,
			(async_ctx*)ctx,
			params[0], params[1], params[2],
			params[3], params[4], params[5],
			params[6], params[7]);
	/* what to do now ? */
	if (async_status>=0) {
		/* async I/O was successfully launched */
		fd = async_status;
	} else if (async_status==ASYNC_NO_FD) {
		/* async was successfully launched but without a FD resume
		 * in this case, we need to push the async ctx back to the
		 * function, so it can trigger the resume later, by itself */
	} else if (async_status==ASYNC_NO_IO) {
		/* no IO, so simply continue with the script */
		shm_free(ctx);
		return 1;
	} else if (async_status==ASYNC_SYNC) {
		/* IO already done in SYNC'ed way */
		goto report;
	} else if (async_status==ASYNC_CHANGE_FD) {
		LM_ERR("Incorrect ASYNC_CHANGE_FD status usage!"
				"You should use this status only from the"
				"resume function in case something went wrong"
				"and you have other alternatives!\n");
		shm_free(ctx);
		return -1;
	} else {
		/* generic error, go for resume route, report it to script */
		shm_free(ctx);
		return -1;
	}

	/* ctx is to be used from this point further */

	if (report_route) {
		ctx->report_route = dup_ref_script_route_in_shm( report_route, 0);
		if (!ref_script_route_is_valid(ctx->report_route)) {
			LM_ERR("failed dup resume route -> ignoring it\n");
			if (ctx->report_route) {
				shm_free(ctx->report_route);
				ctx->report_route = NULL;
			}
		} else {
			if (report_route_param) {
				ctx->report_route_param.s = (char *)(ctx+1);
				ctx->report_route_param.len = report_route_param->len;
				memcpy(ctx->report_route_param.s, report_route_param->s,
					report_route_param->len);
			} else {
				ctx->report_route_param.s = NULL;
				ctx->report_route_param.len = 0;
			}
		}
	}

	if (async_status!=ASYNC_NO_FD) {
		LM_DBG("placing launch job into reactor\n");
		/* place the FD + resume function (as param) into reactor */
		if (reactor_add_reader(fd,F_LAUNCH_ASYNC,RCT_PRIO_ASYNC,(void*)ctx)<0){
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
			goto sync;
		}
	}

	async_status = ASYNC_DONE;

	/* done, return to the script */
	return 1;
sync:
	/* run the resume function */
	LM_DBG("running launch job in sync mode\n");
	do {
		async_status = ASYNC_DONE;
		return_code = ((async_resume_module*)(ctx->async.resume_f))
			( fd, msg, ctx->async.resume_param );
		if (async_status == ASYNC_CHANGE_FD)
			fd = return_code;
	} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
	/* the IO completed, so report now */
report:
	if (ctx->report_route)
		shm_free(ctx->report_route);
	shm_free(ctx);
	if (!ref_script_route_check_and_update(report_route))
		return 1;

	/* run the report route inline */
	req = get_dummy_sip_msg();
	if(req == NULL) {
		LM_ERR("No more memory\n");
		return -1;
	}

	if (report_route_param)
		route_params_push_level(
			sroutes->request[report_route->idx].name,
			report_route_param, NULL,
			launch_route_param_get);

	bak_avps = set_avp_list(&report_avps);

	swap_route_type( bk_rt, REQUEST_ROUTE);
	run_top_route( sroutes->request[report_route->idx], req);
	set_route_type( bk_rt );

	if (report_route_param)
		route_params_pop_level();

	destroy_avp_list(&report_avps);
	set_avp_list(bak_avps);

	release_dummy_sip_msg(req);

	return 1;
}



