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


#ifndef _TM_ASYNC_H_
#define _TM_ASYNC_H_

#include "../../async.h"
#include "../../context.h"
#include "../../profiling.h"
#include "../../usr_avp.h"
#include "h_table.h"


typedef struct _async_tm_ctx {
	/* generic async context - MUST BE FIRST */
	async_ctx  async;
	profiling_ctx_t parent_ctx;
	int parent_ctx_set;
	/* the script route to be used to continue after the resume function;
	 * this is a reference in shm mem, that needs separated free */
	struct script_route_ref *resume_route;
	/* the type of the route where the suspend was done */
	int route_type;
	/* the processing context for the handled message */
	context_p msg_ctx;
	/* the transaction for the handled message */
	struct cell *t;

	enum kill_reason kr;

	/* the transaction that was cancelled by this message */
	struct cell *cancelled_t;
	/* e2e ACK */
	struct cell *e2eack_t;

	/* reply related things */
	struct sip_msg *reply;
	int reply_length;
	int branch;
	/* set if suspended by the per branch onreply route, before running the
	 * global one, which has to be run when resuming */
	int global_onreply;

} async_tm_ctx;

/* the environment of the worker, while running on behalf of a suspended
 * request */
struct async_req_env {
	struct cell *t;
	struct cell *cancelled_t;
	struct cell *e2eack_t;
	struct usr_avp **avps;
	const struct socket_info *si;
};

/* the environment of the worker, while running on behalf of a suspended
 * reply, along with the state of the branch the reply belongs to */
struct async_rpl_env {
	struct cell *t;
	struct usr_avp **avps;
	struct ua_client *uac;
	int msg_status;
	int last_uac_status;
};

/* The context which suspended the reply processed by this worker, if any. To be
 * reset before running an onreply or resume route, in order to find out if the
 * route suspended the reply; only valid right after running the route */
extern async_tm_ctx *async_suspended_reply;


/*  TM function to handle async I/O ops based on trasactions
 */
int t_handle_async(struct sip_msg *msg, struct action* a,
      struct script_route_ref *resume_route,
      unsigned int timeout, void **params);

int t_resume_async(int fd, void *param, int was_timeout);


/*  TM functions to handle async_group(), see async_group.c
 */
int t_handle_async_group(struct sip_msg *msg, struct action *cmds,
      struct script_route_ref *resume_route, unsigned int timeout);

int t_resume_async_group(int fd, void *param, int was_timeout);

int pv_parse_async_group_name(pv_spec_p sp, const str *in);

int pv_check_async_group_name(pv_spec_p sp, int param);

int pv_get_async_group(struct sip_msg *msg, pv_param_t *param,
      pv_value_t *res);


/*  helpers shared by the async() and async_group() support
 */
void async_save_profiling_ctx(async_tm_ctx *ctx);

void async_save_request(async_tm_ctx *ctx, struct cell *t);

int async_enter_request(async_tm_ctx *ctx, struct sip_msg *faked_req,
      struct async_req_env *env);

void async_leave_request(struct cell *t, struct sip_msg *faked_req,
      struct async_req_env *env);

void async_run_request_route(async_tm_ctx *ctx, struct sip_msg *faked_req);

void async_enter_reply(async_tm_ctx *ctx, struct async_rpl_env *env);

void async_leave_reply(struct async_rpl_env *env);

/* what to do with a suspended reply, after running its routes */
enum async_rpl_action {
	ASYNC_RPL_PROCESS,   /* to be further processed by TM */
	ASYNC_RPL_DROP,      /* dropped by script */
	ASYNC_RPL_SUSPENDED, /* suspended again, not our business anymore */
};

enum async_rpl_action async_run_reply_routes(async_tm_ctx *ctx,
      struct async_rpl_env *env);

void async_finish_reply(async_tm_ctx *ctx, struct async_rpl_env *env,
      enum async_rpl_action action);

void async_free_processing_ctx(void);

void run_resume_route( struct script_route_ref *resume_route,
      struct sip_msg *msg, int run_post_cb);


#endif

