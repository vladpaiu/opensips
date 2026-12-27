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
 *  2014-10-16  created (bogdan)
 */

#include "../../dprint.h"
#include "../../async.h"
#include "../../action.h"
#include "../../context.h"
#include "../../reactor_defs.h"
#include "../../profiling.h"
#include <time.h>
#include "h_table.h"
#include "t_lookup.h"
#include "t_msgbuilder.h"
#include "t_cancel.h"
#include "async.h"


extern int return_code; /* from action.c, return code */
extern int _tm_branch_index; /* TM branch index */

async_tm_ctx *async_suspended_reply = NULL;


void run_resume_route( struct script_route_ref * resume_route,
							struct sip_msg *msg, int run_post_cb)
{
	/* run the resume route and if it ends the msg handling (no other aysnc
	 * started), run the post script callbacks. */
	if ( (run_top_route(sroutes->request[resume_route->idx], msg) & ACT_FL_TBCONT) == 0 )
		if (run_post_cb)
			exec_post_req_cb(msg);
}

/* Builds the request saved in transaction and switches the worker to the
 * environment of the suspended request.
 * Returns 0 on success; on error, nothing is changed */
int async_enter_request(async_tm_ctx *ctx, struct sip_msg *faked_req,
													struct async_req_env *env)
{
	static struct ua_client uac;
	struct cell *t = ctx->t;

	/* prepare for resume route, by filling in a phony UAC structure to
	 * trigger the inheritance of the branch specific values */
	uac.br_flags = getb0flags( t->uas.request ) ;
	uac.uri = *GET_RURI( t->uas.request );
	uac.duri = t->uas.request->dst_uri;
	uac.path_vec = t->uas.request->path_vec;
	uac.adv_address = t->uas.request->set_global_address;
	uac.adv_port = t->uas.request->set_global_port;
	if (!fake_req( faked_req /* the fake msg to be built*/,
		t->uas.request, /* the template msg saved in transaction */
		&t->uas, /*the UAS side of the transaction*/
		&uac /* the fake UAC */)
	) {
		LM_ERR("fake_req failed\n");
		return -1;
	}

	/* enviroment setting */
	set_global_context(ctx->msg_ctx);
	env->t = get_t();
	env->e2eack_t = get_e2eack_t();
	env->cancelled_t = get_cancelled_t();
	/* fake transaction */
	set_t( t );
	set_cancelled_t(ctx->cancelled_t);
	set_e2eack_t(ctx->e2eack_t);
	reset_kr();
	set_kr(ctx->kr);
	/* make available the avp list from transaction */
	env->avps = set_avp_list( &t->user_avps );
	/* set default send address to the saved value */
	env->si = bind_address;
	bind_address =
		t->nr_of_outgoings ? TM_BRANCH( t, 0).request.dst.send_sock : NULL;

	return 0;
}

/* Reverts async_enter_request() */
void async_leave_request(struct cell *t, struct sip_msg *faked_req,
													struct async_req_env *env)
{
	/* restore original environment */
	set_t(env->t);
	set_cancelled_t(env->cancelled_t);
	set_e2eack_t(env->e2eack_t);
	/* restore original avp list */
	set_avp_list( env->avps );
	bind_address = env->si;

	free_faked_req( faked_req, t);
	set_global_context(NULL);
}

/* Runs the resume route of a suspended request */
void async_run_request_route(async_tm_ctx *ctx, struct sip_msg *faked_req)
{
	int route;

	/* run the resume_route (some type as the original one) */
	if (!ref_script_route_check_and_update(ctx->resume_route)) {
		LM_ERR("resume route [%s] not present in cfg anymore\n",
			ctx->resume_route->name.s);
	} else {
		swap_route_type(route, ctx->route_type);
		if (ctx->parent_ctx_set)
			profiling_set_ctx(&ctx->parent_ctx);
		run_resume_route( ctx->resume_route, faked_req, 1);
		set_route_type(route);
	}
}

/* Frees the processing ctx if still set, after running the resume route
 * NOTE: it may become null if inside the run_resume_route
 * another async jump was made (and context attached again
 * to transaction) */
void async_free_processing_ctx(void)
{
	if (current_processing_ctx) {
		context_destroy(CONTEXT_GLOBAL, current_processing_ctx);
		pkg_free(current_processing_ctx);
	}
}

int t_resume_async_request(int fd, void*param, int was_timeout)
{
	static struct sip_msg faked_req;
	async_tm_ctx *ctx = (async_tm_ctx *)param;
	struct async_req_env env;
	struct cell *t= ctx->t;

	/* check the marker t==NULL indicating that this resume
	 * makes no sense anymore and it should be discarded. This may happen
	 * when a async start failed and it was handled in sync mode, but
	 * some resume jobs were left set */
	if (t==NULL) {
		LM_DBG("resuming with NULL transaction -> silent discard \n");
		return 0;
	}

	if (valid_async_fd(fd))
		LM_DBG("resuming request on fd %d, transaction %p \n", fd, t);
	else
		LM_DBG("resuming request without a fd, transaction %p \n", t);

	if (async_enter_request( ctx, &faked_req, &env) < 0)
		return 0;

	async_status = ASYNC_DONE; /* assume default status as done */
	/* call the resume function in order to read and handle data */
	return_code = ((async_resume_module*)
		(was_timeout ? ctx->async.timeout_f : ctx->async.resume_f))
		( (valid_async_fd(fd) ? fd: ASYNC_FD_NONE), &faked_req,
		ctx->async.resume_param );
	if (async_status==ASYNC_CONTINUE) {
		/* do not run the resume route */
		goto restore;
	} else if (async_status==ASYNC_DONE_NO_IO) {
		/* don't do any change on the fd, since the module handled everything */
		goto route;
	} else if (async_status==ASYNC_CHANGE_FD) {
		if (return_code<0) {
			LM_ERR("ASYNC_CHANGE_FD: given file descriptor shall be positive!\n");
			goto restore;
		} else if (return_code > 0 && valid_async_fd(fd) && return_code == fd) {
			/*trying to add the same fd; shall continue*/
			LM_CRIT("You are trying to replace the old fd with the same fd!"
					"Will act as in ASYNC_CONTINUE!\n");
			goto restore;
		}

		/* if there was a file descriptor, remove it from the reactor */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
		fd=return_code;

		/* insert the new fd inside the reactor */
		if(reactor_add_reader(fd,F_SCRIPT_ASYNC,RCT_PRIO_ASYNC,(void*)ctx)<0){
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
			do {
				async_status = ASYNC_DONE;
				return_code = ((async_resume_module*)(ctx->async.resume_f))
					(fd, &faked_req, ctx->async.resume_param );
				if (async_status == ASYNC_CHANGE_FD)
					fd=return_code;
			} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
			goto route;
		}

		/* changed fd; now restore old state */
		goto restore;
	}

	if (valid_async_fd(fd)) {
		/* remove from reactor, we are done */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
	}

route:
	if (async_status == ASYNC_DONE_CLOSE_FD && valid_async_fd(fd))
		close(fd);

	async_run_request_route( ctx, &faked_req);

	/* no need for the context anymore */
	if (ctx->resume_route)
		shm_free(ctx->resume_route);
	shm_free(ctx);

	async_free_processing_ctx();

restore:
	async_leave_request( t, &faked_req, &env);

	return 0;
}

/* Switches the worker to the environment of a suspended reply */
void async_enter_reply(async_tm_ctx *ctx, struct async_rpl_env *env)
{
	struct cell *t = ctx->t;

	/* enviroment setting */
	current_processing_ctx = ctx->msg_ctx;
	env->t = get_t();

	/* make available the avp list from transaction */
	env->avps = set_avp_list( &t->user_avps );

	/* fake transaction */
	set_t( t );

	env->msg_status = ctx->reply->REPLY_STATUS;
	/* avoid double lookup of our branch, just get it from ctx */
	env->uac = &TM_BRANCH( t, ctx->branch);
	LM_DBG("org. status uas=%d, uac[%d]=%d local=%d is_invite=%d)\n",
		t->uas.status, ctx->branch, env->uac->last_received,
		is_local(t), is_invite(t));
	env->last_uac_status = env->uac->last_received;

	_tm_branch_index = ctx->branch;
}

/* Reverts async_enter_reply() */
void async_leave_reply(struct async_rpl_env *env)
{
	/* restore original environment */
	set_t(env->t);
	/* restore original avp list */
	set_avp_list( env->avps );

	current_processing_ctx = NULL;
}

/* applies over the @dst flags only the changes done from @old to @new */
#define pass_flag_changes(_dst, _old, _new) \
	(_dst) = ((_dst) & ~((_old)^(_new))) | ((_new) & ((_old)^(_new)))

/* Runs the routes still to be run for a suspended reply: the resume route and,
 * if postponed, the global onreply route */
enum async_rpl_action async_run_reply_routes(async_tm_ctx *ctx,
													struct async_rpl_env *env)
{
	enum async_rpl_action action = ASYNC_RPL_PROCESS;
	struct usr_avp *avps = NULL, **bk_avps = NULL;
	struct sip_msg *reply = ctx->reply;
	struct cell *t = ctx->t;
	unsigned int flags, br_flags;
	int route, rc, pass_flags;

	/* With async(), the flags changed by the resume route are not passed to the
	 * transaction. But if the global onreply route is run here too, its flags
	 * must get there, as when run by reply_received() */
	pass_flags = ctx->async.group || ctx->global_onreply;
	if (pass_flags) {
		/* maybe changed by other replies in the meantime */
		if (t->uas.request)
			reply->flags = t->uas.request->flags;
		setb0flags( reply, env->uac->br_flags);
	}
	flags = reply->flags;
	br_flags = getb0flags( reply );

	async_suspended_reply = NULL;

	/* run the resume_route (some type as the original one) */
	if (!ref_script_route_check_and_update(ctx->resume_route)) {
		LM_ERR("resume route [%s] not present in cfg anymore\n",
			ctx->resume_route->name.s);
	} else {
		swap_route_type(route, ctx->route_type);
		if (ctx->parent_ctx_set)
			profiling_set_ctx(&ctx->parent_ctx);
		/* do not run any post script callback, we are a reply */
		run_resume_route( ctx->resume_route, reply, 0);
		set_route_type(route);
	}

	if (async_suspended_reply) {
		/* suspended again by the resume route, so it is up to the new context
		 * to take care of whatever is left to be done for this reply */
		async_suspended_reply->global_onreply = ctx->global_onreply;
		action = ASYNC_RPL_SUSPENDED;
	} else if (ctx->global_onreply &&
	ref_script_route_check_and_update(t->on_reply)) {
		/* same AVPs as when run by reply_received() */
		if (!onreply_avp_mode)
			bk_avps = set_avp_list( &avps );

		swap_route_type(route, ONREPLY_ROUTE);
		rc = run_top_route(sroutes->onreply[t->on_reply->idx], reply);
		set_route_type(route);

		if (!onreply_avp_mode) {
			set_avp_list( bk_avps );
			destroy_avp_list( &avps );
		}

		if (async_suspended_reply) {
			action = ASYNC_RPL_SUSPENDED;
		} else if ((rc & ACT_FL_DROP) && reply->REPLY_STATUS < 200) {
			LM_DBG("dropping provisional reply %d\n", reply->REPLY_STATUS);
			return ASYNC_RPL_DROP;
		}
	}

	/* a group takes the flags from transaction when resuming, see above */
	if (action == ASYNC_RPL_SUSPENDED && async_suspended_reply->async.group)
		pass_flags = 1;

	if (pass_flags) {
		pass_flag_changes( env->uac->br_flags, br_flags, getb0flags(reply));
		if (t->uas.request)
			pass_flag_changes( t->uas.request->flags, flags, reply->flags);
	}

	return action;
}

/* Finishes the processing of a suspended reply, after running its routes, and
 * frees the reply. If @onreply_avp_mode is set, the replies must be locked;
 * they are not locked anymore when returning */
void async_finish_reply(async_tm_ctx *ctx, struct async_rpl_env *env,
												enum async_rpl_action action)
{
	struct cell *t = ctx->t;

	if (action == ASYNC_RPL_PROCESS) {
		/* DO TM suspended actions to decide if we need to relay */
		if (!onreply_avp_mode)
			/* if we haven't locked above to run route under lock,
			 * lock things now as we process the reply */
			LOCK_REPLIES(t);

		process_reply_and_timer(t, ctx->branch, env->msg_status, ctx->reply,
			env->last_uac_status, env->uac);
	} else if (onreply_avp_mode) {
		UNLOCK_REPLIES(t);
	}

	/* if suspended again, the transaction is still referenced by the reply */
	if (action != ASYNC_RPL_SUSPENDED)
		t_unref(ctx->reply);

	_tm_branch_index = 0;

	/* cleanup any PKG lumps that we might have added in the resume route */
	del_notflaged_lumps( &(ctx->reply->add_rm), LUMPFLAG_SHMEM );
	del_notflaged_lumps( &(ctx->reply->body_lumps), LUMPFLAG_SHMEM );
	del_nonshm_lump_rpl( &(ctx->reply->reply_lump) );


	/* we need to cleaup the clone that we made
	 * any internal callsback might try to do extra parsing which will
	 * allocate pkg mem - free that now if outside our memory zone */
	clean_msg_clone(ctx->reply,ctx->reply,ctx->reply+ctx->reply_length);
	/* and free the message */
	free_cloned_msg(ctx->reply);
}

int t_resume_async_reply(int fd, void*param, int was_timeout)
{
	async_tm_ctx *ctx = (async_tm_ctx *)param;
	struct async_rpl_env env;
	struct cell *t= ctx->t;
	enum async_rpl_action action;

	if (valid_async_fd(fd))
		LM_DBG("resuming reply on fd %d, transaction %p \n", fd, t);
	else
		LM_DBG("resuming reply without a fd, transaction %p \n", t);


	async_enter_reply( ctx, &env);

	async_status = ASYNC_DONE; /* assume default status as done */

	/* we run the resume callback under lock, if needed 
	 * the resume function might touch the AVP list, so
	 * we need to protect that from other incoming replies on this transaction */
	if (onreply_avp_mode)
		LOCK_REPLIES(t);

	/* call the resume function in order to read and handle data */
	return_code = ((async_resume_module*)
		(was_timeout ? ctx->async.timeout_f : ctx->async.resume_f))
		( (valid_async_fd(fd) ? fd: ASYNC_FD_NONE), ctx->reply,
		ctx->async.resume_param );

	if (async_status==ASYNC_CONTINUE) {
		/* do not run the resume route */
		if (onreply_avp_mode)
			UNLOCK_REPLIES(t);
		goto restore;
	} else if (async_status==ASYNC_DONE_NO_IO) {
		/* don't do any change on the fd, since the module handled everything */
		goto route;
	} else if (async_status==ASYNC_CHANGE_FD) {
		if (return_code<0) {
			LM_ERR("ASYNC_CHANGE_FD: given file descriptor shall be positive!\n");
			goto restore;
		} else if (return_code > 0 && valid_async_fd(fd) && return_code == fd) {
			/*trying to add the same fd; shall continue*/
			LM_CRIT("You are trying to replace the old fd with the same fd!"
					"Will act as in ASYNC_CONTINUE!\n");
			if (onreply_avp_mode)
				UNLOCK_REPLIES(t);
			goto restore;
		}

		/* if there was a file descriptor, remove it from the reactor */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
		fd=return_code;

		/* insert the new fd inside the reactor */
		if(reactor_add_reader(fd,F_SCRIPT_ASYNC,RCT_PRIO_ASYNC,(void*)ctx)<0) {
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
			do {
				async_status = ASYNC_DONE;
				return_code = ((async_resume_module*)ctx->async.resume_f)(
						fd, ctx->reply,	ctx->async.resume_param );
				if (async_status == ASYNC_CHANGE_FD)
					fd=return_code;
			} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
			goto route;
		}

		/* changed fd; now restore old state */
		if (onreply_avp_mode)
			UNLOCK_REPLIES(t);
		goto restore;
	}

	if (valid_async_fd(fd)) {
		/* remove from reactor, we are done */
		reactor_del_reader(fd, -1, IO_FD_CLOSING);
	}

route:
	if (async_status == ASYNC_DONE_CLOSE_FD && valid_async_fd(fd))
		close(fd);

	action = async_run_reply_routes( ctx, &env);

	async_finish_reply( ctx, &env, action);

	/* no need for the context anymore */
	if (ctx->resume_route)
		shm_free(ctx->resume_route);
	shm_free(ctx);

	async_free_processing_ctx();

restore:
	async_leave_reply( &env);

	return 0;
}	

/* function triggered from reactor in order to continue the processing
 */
int t_resume_async(int fd, void *param, int was_timeout)
{
	async_tm_ctx *ctx = (async_tm_ctx *)param;
	int rc;

	/* part of an async_group() ? Only the generic async context may be
	 * accessed here, see launch() with functions not using a fd */
	if (ctx->async.group)
		return t_resume_async_group( fd, param, was_timeout);

	if (current_processing_ctx) {
		LM_CRIT("BUG - a context is already set (%p), overwriting it...\n",
		        current_processing_ctx);
		set_global_context(NULL);
	}

	profiling_proc_enter( LEVEL_SIP,
		sss_merge256( ctx->async.resume_f_name, " -> ",
			ctx->resume_route->name.s),
		0 );

	/* for now we only support async in REQUEST and ONREPLY routes,
	 * dispatch to the correct resume function */
	if (ctx->reply) {
		rc = t_resume_async_reply(fd,param,was_timeout); 
	} else
		rc = t_resume_async_request(fd,param,was_timeout); 

	profiling_proc_exit( LEVEL_SIP, "async-cfg resume handler", rc );

	return rc;
}


/* Saves the profiling context to be continued by the resume route */
void async_save_profiling_ctx(async_tm_ctx *ctx)
{
	ctx->parent_ctx_set = profiling_get_ctx(&ctx->parent_ctx);
	if (ctx->parent_ctx_set) {
		struct timespec ts;
		int have_sys = 0;
		int have_steady = 0;
		if (clock_gettime(CLOCK_REALTIME, &ts) == 0) {
			ctx->parent_ctx.start_system_ns = ((uint64_t)ts.tv_sec * 1000000000ULL) + (uint64_t)ts.tv_nsec;
			have_sys = 1;
		}
		if (clock_gettime(CLOCK_MONOTONIC, &ts) == 0) {
			ctx->parent_ctx.start_steady_ns = ((uint64_t)ts.tv_sec * 1000000000ULL) + (uint64_t)ts.tv_nsec;
			have_steady = 1;
		}
		if (have_sys && have_steady)
			ctx->parent_ctx.has_start_time = 1;
	}
}

/* Saves the environment of the request to be suspended and detaches it from
 * the current worker */
void async_save_request(async_tm_ctx *ctx, struct cell *t)
{
	ctx->msg_ctx = current_processing_ctx;
	ctx->t = t;
	ctx->kr = get_kr();

	ctx->cancelled_t = get_cancelled_t();
	ctx->e2eack_t = get_e2eack_t();

	set_global_context(NULL);
	set_t(T_UNDEFINED);
	reset_cancelled_t();
	reset_e2eack_t();
}


int t_handle_async(struct sip_msg *msg, struct action* a,
										struct script_route_ref *resume_route,
										unsigned int timeout, void **params)
{
	async_tm_ctx *ctx = NULL;
	struct cell *t;
	int r;
	int fd = 0;

	/* create transaction and save everything into transaction */
	t=get_t();
	if ( t==0 || t==T_UNDEFINED ) {
		/* create transaction */
		r = t_newtran( msg , 1 /*full uas clone*/ );
		if (r==0) {
			/* retransmission -> no follow up; we return a negative
			 * code to indicate do_action that the top route is
			 * is completed (there no resume route to follow) */
			return -1;
		} else if (r<0) {
			LM_ERR("could not create a new transaction\n");
			goto failure;
		}
		t=get_t();
	} else {
		/* update the cloned UAS (from transaction)
		 * with data from current msg */
		if ((t->uas.request) && (route_type==REQUEST_ROUTE))
			update_cloned_msg_from_msg( t->uas.request, msg);
	}

	/* run the function (the action) and get back from it the FD,
	 * resume function and param */
	if ( a->type!=AMODULE_T || a->elem[0].type!=ACMD_ST ||
	a->elem[0].u.data==NULL ) {
		LM_CRIT("BUG - invalid action for async I/O - it must be"
			" a MODULE_T ACMD_ST \n");
		goto failure;
	}

	if ( (ctx=shm_malloc(sizeof(async_tm_ctx)))==NULL) {
		LM_ERR("failed to allocate new ctx\n");
		goto failure;
	}

	memset(ctx,0,sizeof(async_tm_ctx));
	ctx->async.timeout_s = timeout;
	async_save_profiling_ctx( ctx );

	async_status = ASYNC_NO_IO; /*assume default status "no IO done" */
	return_code = ((const acmd_export_t*)(a->elem[0].u.data_const))->function(msg,
			(async_ctx*)ctx,
			params[0], params[1], params[2],
			params[3], params[4], params[5],
			params[6], params[7]);
	/* what to do now ? */
	if (async_status>=0) {
		/* async I/O was successfully launched */
		fd = async_status;
		if (msg->REQ_METHOD==METHOD_ACK ||
		/* ^^^ end2end ACK, there is no actual transaction here */
		t->uas.request==NULL
		/* ^^^ local requests do not support async in local route */
		) {
			goto sync;
		}
	} else if (async_status==ASYNC_NO_FD) {
		/* async was successfully launched but without a FD resume
		 * in this case, we need to push the async ctx back to the
		 * function, so it can trigger the resume later, by itself */
	} else if (async_status==ASYNC_NO_IO) {
		/* no IO, so simply go for resume route */
		goto resume;
	} else if (async_status==ASYNC_SYNC) {
		/* IO already done in SYNC'ed way */
		goto resume;
	} else if (async_status==ASYNC_CHANGE_FD) {
		LM_ERR("Incorrect ASYNC_CHANGE_FD status usage!"
				"You should use this status only from the"
				"resume function in case something went wrong"
				"and you have other alternatives!\n");
		/* FIXME should we go to resume or exit? as it's quite 
		   an invalid scenario */
		goto resume;
	} else {
		/* generic error, go for resume route */
		goto resume;
	}

	/* do we have a reactor in this process, to handle this
	   asyn I/O ? */
	if ( 0/*reactor_exists()*/ ) {
		/* no reactor, so we directly call the resume function
		   which will block waiting for data */
		goto sync;
	}

	if (route_type == REQUEST_ROUTE) {
		/* for request route we allow async,
		 * no prep needs to be done, just go there */
		goto async;
	} else if (route_type == ONREPLY_ROUTE) {
		/* for reply route we allow async,
		 * but need to first clone the reply in shm */
		ctx->reply = sip_msg_cloner(msg,&ctx->reply_length,1);
		if (ctx->reply == NULL) {
			LM_ERR("Failed to store reply copy \n");
			goto failure;
		}
		ctx->branch = _tm_branch_index;
		goto async;
	} else {
		LM_WARN("async detected in non-request or reply route\n");
		goto sync;
	}

async:

	ctx->resume_route = dup_ref_script_route_in_shm(resume_route, 0);
	if (!ref_script_route_is_valid(ctx->resume_route)) {
		LM_ERR("failed dup resume route -> act in sync mode\n");
		goto sync;
	}
	ctx->route_type = route_type;

	if (async_status!=ASYNC_NO_FD) {
		LM_DBG("placing async job into reactor with timeouts %d/%d\n",
		        timeout, ctx->async.timeout_s);

		/* check if timeout should be used */
		if (timeout && ctx->async.timeout_f==NULL) {
			timeout = 0;
			LM_ERR("this async function has no support for timeouts -- "
			       "still using an infinite timeout!\n");
		}

		if (ctx->async.timeout_f && ctx->async.timeout_s
		        && (!timeout || ctx->async.timeout_s < timeout))
			timeout = ctx->async.timeout_s;

		/* place the FD + resume function (as param) into reactor */
		if (reactor_add_reader_with_timeout( fd, F_SCRIPT_ASYNC,
		RCT_PRIO_ASYNC, timeout, (void*)ctx)<0) {
			LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
		 	/* as attaching to reactor failed, we have to run in sync mode,
			 * so we have to restore the environment -- razvanc */
			goto sync;
		}
	}

	async_save_request( ctx, t );
	if (ctx->reply)
		async_suspended_reply = ctx;

	/* done, break the script */
	return 0;

sync:
	/* as a marker of SYNC-handling of an ASYNC operation the `t`
	 * (transaction) is NULL - this will be used by
	 * the resume function t_resume_async_request() to actually ignore
	 * any resume attempts on jobs which actually did not covert into
	 * an async op (like a failed async +  ebr_wait due to wrong route type) */

	/* run the resume function */
	do {
		async_status = ASYNC_DONE;
		return_code = ((async_resume_module*)(ctx->async.resume_f))
			( fd, msg, ctx->async.resume_param );
		if (async_status == ASYNC_CHANGE_FD)
			fd = return_code;
		if (async_status == ASYNC_DONE_CLOSE_FD)
			close(fd);
	} while(async_status==ASYNC_CONTINUE||async_status==ASYNC_CHANGE_FD);
	/* get rid of the context, useless at this point further */
	if (ctx->resume_route)
		shm_free(ctx->resume_route);
	shm_free(ctx);
	/* run the resume route in sync mode */
	run_resume_route( resume_route, msg, (route_type!=REQUEST_ROUTE)?0:1);

	/* break original script */
	return 0;

failure:
	/* execute here the resume route with failure indication */
	return_code = -1;
resume:
	/* get rid of the context, useless at this point further */
	if (ctx) {
		if (ctx->resume_route)
			shm_free(ctx->resume_route);
		shm_free(ctx);
	}
	/* run the resume route */
	run_resume_route( resume_route, msg, (route_type!=REQUEST_ROUTE)?0:1);
	/* the triggering route is terminated and whole script ended */
	return 0;
}
