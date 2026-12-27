/*
 * Copyright (C) 2026 OpenSIPS Solutions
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
 */

/*
 * Support for the async_group() statement - several async functions running in
 * parallel on behalf of the same SIP request or reply. The message is suspended
 * once, and its resume route is run once, after all the functions are completed.
 *
 * All the functions are started, completed and timed out by the same worker,
 * so there is no concurrency over the group itself.
 */

#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "../../dprint.h"
#include "../../async.h"
#include "../../action.h"
#include "../../context.h"
#include "../../mod_fix.h"
#include "../../reactor_defs.h"
#include "../../profiling.h"
#include "../../sr_module.h"
#include "../../timer.h"
#include "../../ut.h"
#include "h_table.h"
#include "lock.h"
#include "sip_msg.h"
#include "t_lookup.h"
#include "t_reply.h"
#include "async.h"


enum async_op_state {
	ASYNC_OP_DONE = 0,  /* completed (or never started) */
	ASYNC_OP_PENDING,   /* to be resumed by the reactor or by the module */
	ASYNC_OP_BLOCKING,  /* the worker has to wait for it */
};

/* one of the functions of the group */
struct async_op {
	/* generic async context, this is what the module function gets and
	 * what comes back when resuming - MUST BE FIRST */
	async_ctx async;
	/* the function itself */
	const acmd_export_t *acmd;
	enum async_op_state state;
	int fd;
	/* when to give up waiting (uticks), 0 if never */
	utime_t expires;
	/* the return code of the function */
	int rc;
};

enum async_group_status {
	ASYNC_GROUP_COMPLETE = 0, /* all the functions succeeded */
	ASYNC_GROUP_FAILED,       /* all completed, but at least one failed */
	ASYNC_GROUP_DEADLINE,     /* at least one was not completed in time */
	ASYNC_GROUP_ERROR,        /* not able to run the functions at all */
};

static const str_const async_group_status_names[] = {
	str_const_init("complete"),
	str_const_init("failed"),
	str_const_init("deadline"),
	str_const_init("error"),
};

struct _async_group {
	/* the suspended message; its generic async context is used only to tell
	 * that this is a group (there is no function behind it) */
	async_tm_ctx req;
	enum async_group_status status;
	/* when to give up waiting (uticks), 0 if never */
	utime_t expires;
	/* the functions still to be completed */
	int pending;
	int size;
	/* room to wait for all the functions, when the reactor is not an option */
	struct pollfd *pfds;
	struct async_op ops[];
};

/* the group whose resume route is currently running */
static const struct _async_group *active_group;

/* used when not able to run any of the functions */
static const struct _async_group failed_group = {.status = ASYNC_GROUP_ERROR};

extern int return_code; /* from action.c, return code */
extern int _tm_branch_index; /* TM branch index */


/* the time left, in seconds (rounded up) as this is the reactor resolution;
 * at least 1, as 0 stands for "no timeout" */
static inline unsigned int seconds_left(utime_t expires)
{
	utime_t now = get_uticks();

	return expires <= now ? 1 : (expires - now + 999999) / 1000000;
}


static void free_async_group(struct _async_group *g)
{
	if (g->req.resume_route)
		shm_free(g->req.resume_route);
	shm_free(g);
}


/* makes the results of the group available while running its resume route;
 * returns the previous ones, to be restored */
static const struct _async_group *set_active_group(
											const struct _async_group *g)
{
	const struct _async_group *old = active_group;

	active_group = g;
	return_code = g->status == ASYNC_GROUP_COMPLETE ? 1 : -1;

	return old;
}


/* to be called when there is nothing else to wait for, before running the
 * resume route */
static void set_group_status(struct _async_group *g)
{
	int i;

	/* a timeout is already known */
	if (g->status != ASYNC_GROUP_COMPLETE)
		return;

	for (i = 0; i < g->size; i++)
		if (async_group_is_failure(g->ops[i].acmd->name, g->ops[i].rc)) {
			g->status = ASYNC_GROUP_FAILED;
			return;
		}
}


/* calls the resume (or timeout) function of an operation;
 * returns the async status reported by the function */
static int call_async_op(struct async_op *op, struct sip_msg *msg,
															int was_timeout)
{
	async_status = ASYNC_DONE; /* assume default status as done */
	op->rc = ((async_resume_module*)
		(was_timeout ? op->async.timeout_f : op->async.resume_f))
		( valid_async_fd(op->fd) ? op->fd : ASYNC_FD_NONE, msg,
		op->async.resume_param );

	return async_status;
}


static void complete_async_op(struct _async_group *g, struct async_op *op,
															int was_timeout)
{
	op->state = ASYNC_OP_DONE;
	op->fd = ASYNC_FD_NONE;
	g->pending--;

	if (was_timeout)
		g->status = ASYNC_GROUP_DEADLINE;

	LM_DBG("async op %d of group %p completed with %d%s, %d left\n",
		(int)(op - g->ops), g, op->rc, was_timeout ? " (timeout)" : "",
		g->pending);
}


/* resumes an operation the worker is blocked for */
static void resume_blocking_op(struct _async_group *g, struct async_op *op,
										struct sip_msg *msg, int was_timeout)
{
	switch (call_async_op(op, msg, was_timeout)) {
		case ASYNC_CONTINUE:
			if (was_timeout)
				op->expires = 0;
			return;
		case ASYNC_CHANGE_FD:
			if (op->rc >= 0)
				op->fd = op->rc;
			else
				LM_ERR("ASYNC_CHANGE_FD: given file descriptor shall be "
					"positive!\n");
			return;
		case ASYNC_DONE_CLOSE_FD:
			close(op->fd);
			break;
	}

	complete_async_op(g, op, was_timeout);
}


static inline utime_t get_monotonic_us(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (utime_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}


/* Blocks the worker until all the operations which could not be left to the
 * reactor are completed. All of them are watched at the same time, so each one
 * makes progress as soon as it has data, regardless of the others */
static void wait_async_ops(struct _async_group *g, struct sip_msg *msg)
{
	struct async_op *op;
	utime_t start, start_uticks, now;
	int i, n, tout, left, ready, was_timeout;

	start = get_monotonic_us();
	start_uticks = get_uticks();

	while (1) {
		/* the uticks advance in big steps (and not at all while starting up),
		 * so use them only as a reference */
		now = start_uticks + (get_monotonic_us() - start);

		for (i = 0, n = 0, tout = -1; i < g->size; i++) {
			op = &g->ops[i];
			if (op->state != ASYNC_OP_BLOCKING)
				continue;

			g->pfds[n].fd = op->fd;
			g->pfds[n].events = POLLIN;
			g->pfds[n].revents = 0;
			n++;

			if (op->expires) {
				left = op->expires <= now ? 0 :
					(int)((op->expires - now + 999) / 1000);
				if (tout < 0 || left < tout)
					tout = left;
			}
		}
		if (n == 0)
			return;

		if (poll(g->pfds, n, tout) < 0) {
			if (errno == EINTR)
				continue;
			LM_ERR("failed to wait for %d fds: %s\n", n, strerror(errno));
			/* let the functions find out what is wrong with their fds */
			for (i = 0; i < n; i++)
				g->pfds[i].revents = POLLERR;
		}

		now = start_uticks + (get_monotonic_us() - start);

		/* same operations, in the same order as above */
		for (i = 0, n = 0; i < g->size; i++) {
			op = &g->ops[i];
			if (op->state != ASYNC_OP_BLOCKING)
				continue;

			ready = g->pfds[n++].revents != 0;
			was_timeout = !ready && op->expires && op->expires <= now;
			if (ready || was_timeout)
				resume_blocking_op(g, op, msg, was_timeout);
		}
	}
}


/* Starts one of the functions, on the @msg and with the environment of the
 * message, exactly as async() does it. The @setup actions (if any), placed
 * before @a, are to be run right before starting it */
static void start_async_op(struct _async_group *g, struct async_op *op,
						struct action *setup, struct action *a,
						struct sip_msg *msg, int blocking)
{
	const acmd_export_t *acmd = op->acmd;
	void *cmdp[MAX_CMD_PARAMS] = {NULL};
	pv_value_t tmp_vals[MAX_CMD_PARAMS];
	unsigned int timeout = 0;
	int status;

	if (g->expires) {
		if (g->expires <= get_uticks()) {
			LM_ERR("no time left to start async function <%s> in %s,"
				" line %d\n", acmd->name, a->file, a->line);
			g->status = ASYNC_GROUP_DEADLINE;
			return;
		}
		timeout = seconds_left(g->expires);
	}
	op->async.timeout_s = timeout;

	if (setup) {
		/* these functions prepare whatever request this process sends next,
		 * so be sure it is the one of our function, and not of another call */
		if (get_cmd_fixups(msg, acmd->params, a->elem, cmdp, tmp_vals) < 0)
			goto fixup_error;
		if (free_cmd_fixups(acmd->params, a->elem, cmdp) < 0)
			goto fixup_error;

		for ( ; setup != a; setup = setup->next)
			if (do_action(setup, msg) < 0)
				LM_ERR("function <%s> failed in %s, line %d\n",
					((const cmd_export_t *)setup->elem[0].u.data_const)->name,
					setup->file, setup->line);
	}

	if (get_cmd_fixups(msg, acmd->params, a->elem, cmdp, tmp_vals) < 0)
		goto fixup_error;

	async_status = ASYNC_NO_IO; /*assume default status "no IO done" */
	op->rc = acmd->function(msg, &op->async,
		cmdp[0], cmdp[1], cmdp[2],
		cmdp[3], cmdp[4], cmdp[5],
		cmdp[6], cmdp[7]);
	status = async_status;

	if (free_cmd_fixups(acmd->params, a->elem, cmdp) < 0)
		LM_ERR("Failed to free fixups for async command <%s> in %s,"
			" line %d\n", acmd->name, a->file, a->line);

	if (status == ASYNC_NO_FD) {
		/* the function will trigger the resume later, by itself */
		op->state = ASYNC_OP_PENDING;
		g->pending++;
		return;
	} else if (status < 0) {
		/* already completed, one way or another */
		LM_DBG("async function <%s> completed with %d (status %d)\n",
			acmd->name, op->rc, status);
		return;
	}

	/* async I/O was successfully launched */
	op->fd = status;
	op->state = blocking ? ASYNC_OP_BLOCKING : ASYNC_OP_PENDING;
	g->pending++;

	if (timeout && op->async.timeout_f==NULL) {
		timeout = 0;
		LM_ERR("async function <%s> has no support for timeouts -- "
			"still using an infinite timeout!\n", acmd->name);
	}
	/* the function may ask for less */
	if (op->async.timeout_f && op->async.timeout_s
	&& (!timeout || op->async.timeout_s < timeout))
		timeout = op->async.timeout_s;
	if (timeout)
		op->expires = get_uticks() + (utime_t)timeout * 1000000;

	/* place the FD + resume function (as param) into reactor */
	if (!blocking && reactor_add_reader_with_timeout( op->fd, F_SCRIPT_ASYNC,
	RCT_PRIO_ASYNC, timeout, (void*)&op->async)<0) {
		LM_ERR("failed to add async FD to reactor -> act in sync mode\n");
		op->state = ASYNC_OP_BLOCKING;
	}
	return;

fixup_error:
	LM_ERR("Failed to get fixups for async command <%s> in %s,"
		" line %d\n", acmd->name, a->file, a->line);
}


/* The script of a reply has its own AVPs, unless it uses the ones of the
 * transaction (see onreply_avp_mode), and they are lost when suspending the
 * reply. So the AVPs set by the functions completed on spot have to be moved to
 * transaction, where the other functions will set theirs. This is how to tell
 * them from the AVPs set by the script (bit not used by the AVP support) */
#define AVP_NOT_FROM_GROUP (1<<15)

static void mark_avps(struct usr_avp *avp)
{
	for ( ; avp; avp = avp->next)
		avp->flags |= AVP_NOT_FROM_GROUP;
}

static void unmark_avps(struct usr_avp *avp)
{
	for ( ; avp; avp = avp->next)
		avp->flags &= ~AVP_NOT_FROM_GROUP;
}

static void move_group_avps(struct usr_avp **from, struct usr_avp **to)
{
	struct usr_avp *avp, *first = NULL, **last = &first;

	while ((avp = *from) != NULL) {
		if (avp->flags & AVP_NOT_FROM_GROUP) {
			from = &avp->next;
		} else {
			*from = avp->next;
			*last = avp;
			last = &avp->next;
		}
	}

	/* keep them in front of the existing ones, as if just added */
	*last = *to;
	*to = first;
}


/* Stores the message as changed so far, to be found by the functions still to
 * be completed and by the resume route.
 * Returns 0 on success or -1 if not possible */
static int store_group_msg(struct _async_group *g, struct cell *t,
							struct sip_msg *msg, struct usr_avp **rpl_avps)
{
	if (g->req.route_type == REQUEST_ROUTE) {
		/* already stored by transaction, only the changes done by the
		 * completed functions are missing */
		if (g->pending < g->size) {
			LOCK_REPLIES(t);
			update_cloned_msg_from_msg( t->uas.request, msg);
			UNLOCK_REPLIES(t);
		}
		return 0;
	}

	/* the replies are not kept by the transaction, so we need our own copy */
	g->req.reply = sip_msg_cloner(msg, &g->req.reply_length, 1);
	if (g->req.reply == NULL) {
		LM_ERR("failed to store a copy of the reply\n");
		return -1;
	}
	g->req.branch = _tm_branch_index;

	if (rpl_avps) {
		LOCK_REPLIES(t);
		move_group_avps(rpl_avps, &t->user_avps);
		UNLOCK_REPLIES(t);
	}

	return 0;
}


int t_handle_async_group(struct sip_msg *msg, struct action *cmds,
						struct script_route_ref *resume_route,
						unsigned int timeout)
{
	const struct _async_group *old_group;
	struct _async_group *g = NULL;
	struct action *a, *setup;
	struct usr_avp **rpl_avps = NULL;
	struct cell *t;
	size_t len;
	int size, i, r, blocking;

	t = get_t();
	if (route_type == REQUEST_ROUTE) {
		/* create transaction and save everything into transaction */
		if ( t==0 || t==T_UNDEFINED ) {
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
			t = get_t();
		} else if (t->uas.request) {
			/* update the cloned UAS (from transaction)
			 * with data from current msg */
			update_cloned_msg_from_msg( t->uas.request, msg);
		}
	}

	/* There is no way to continue later without a transaction (end2end ACKs or
	 * the replies seen by the default onreply route) or if the transaction does
	 * not keep the message (local requests). Also, all the other routes are run
	 * by TM or by core expecting them to be completed when returning */
	blocking = t==0 || t==T_UNDEFINED || t->uas.request==NULL;
	if (route_type == REQUEST_ROUTE)
		blocking |= msg->REQ_METHOD == METHOD_ACK;
	else if (route_type != ONREPLY_ROUTE)
		blocking = 1;
	if (blocking && route_type != REQUEST_ROUTE)
		LM_WARN("async_group cannot suspend this route, the worker "
			"will block until it completes\n");

	for (a = cmds, size = 0; a; a = a->next)
		if (a->type == AMODULE_T)
			size++;

	len = sizeof *g + size * (sizeof g->ops[0] + sizeof g->pfds[0]);
	g = shm_malloc(len);
	if (!g) {
		LM_ERR("failed to allocate new async group\n");
		goto failure;
	}
	memset(g, 0, len);
	g->size = size;
	g->pfds = (struct pollfd *)&g->ops[size];
	g->req.async.group = g;

	g->req.resume_route = dup_ref_script_route_in_shm(resume_route, 0);
	if (!ref_script_route_is_valid(g->req.resume_route)) {
		LM_ERR("failed dup resume route\n");
		goto failure;
	}
	g->req.route_type = route_type;
	async_save_profiling_ctx(&g->req);
	if (timeout)
		g->expires = get_uticks() + (utime_t)timeout * 1000000;

	if (!blocking && route_type == ONREPLY_ROUTE &&
	get_avp_list() != &t->user_avps) {
		rpl_avps = get_avp_list();
		mark_avps(*rpl_avps);
	}

	for (a = cmds, setup = NULL, i = 0; a; a = a->next) {
		if (a->type != AMODULE_T) {
			/* one or more functions preparing the next async one */
			if (!setup)
				setup = a;
			continue;
		}

		g->ops[i].async.group = g;
		g->ops[i].acmd = (const acmd_export_t *)a->elem[0].u.data_const;
		g->ops[i].fd = ASYNC_FD_NONE;
		g->ops[i].rc = -1;
		start_async_op(g, &g->ops[i], setup, a, msg, blocking);
		setup = NULL;
		i++;
	}

	/* all of them are started now, so they run in parallel */
	wait_async_ops(g, msg);

	if (g->pending && !blocking && store_group_msg(g, t, msg, rpl_avps) < 0) {
		/* nothing to come back to, so take everything back from the reactor */
		for (i = 0; i < size; i++)
			if (g->ops[i].state == ASYNC_OP_PENDING &&
			valid_async_fd(g->ops[i].fd)) {
				reactor_del_reader(g->ops[i].fd, -1, 0);
				g->ops[i].state = ASYNC_OP_BLOCKING;
			}
		blocking = 1;
		wait_async_ops(g, msg);
	}

	if (rpl_avps)
		unmark_avps(*rpl_avps);

	if (g->pending && !blocking) {
		async_save_request( &g->req, t );
		if (g->req.reply)
			async_suspended_reply = &g->req;

		LM_DBG("group %p suspended, %d/%d functions pending\n",
			g, g->pending, size);
		/* done, break the script */
		return 0;
	}

	/* the functions still pending will resume by themselves, but there is no
	 * way to wait for them here; so, as far as the script is concerned, they
	 * failed */
	for (i = 0; g->pending && i < size; i++)
		if (g->ops[i].state == ASYNC_OP_PENDING) {
			LM_ERR("async function <%s> cannot be used in this route\n",
				g->ops[i].acmd->name);
			g->ops[i].rc = -1;
		}

	/* everything is completed, so simply go for resume route */
	async_status = ASYNC_DONE;
	set_group_status(g);
	old_group = set_active_group(g);
	run_resume_route( resume_route, msg, route_type==REQUEST_ROUTE);
	active_group = old_group;

	/* if there are functions still pending, the group will be passed back when
	 * they resume, see discard_async_op() */
	if (g->pending == 0)
		free_async_group(g);
	/* the triggering route is terminated and whole script ended */
	return 0;

failure:
	if (g)
		free_async_group(g);
	/* execute here the resume route with failure indication */
	async_status = ASYNC_DONE;
	old_group = set_active_group(&failed_group);
	run_resume_route( resume_route, msg, route_type==REQUEST_ROUTE);
	active_group = old_group;
	return 0;
}


/* Resumes one of the operations, by running its function.
 * Returns 1 if the operation is completed or 0 if still in progress */
static int resume_async_op(struct _async_group *g, struct async_op *op,
										struct sip_msg *msg, int was_timeout)
{
	unsigned int timeout;
	int status;

	status = call_async_op(op, msg, was_timeout);

	switch (status) {
		case ASYNC_CONTINUE:
			return 0;

		case ASYNC_DONE_NO_IO:
			/* don't do any change on the fd, since the module handled
			 * everything */
			break;

		case ASYNC_CHANGE_FD:
			if (op->rc < 0) {
				LM_ERR("ASYNC_CHANGE_FD: given file descriptor shall be "
					"positive!\n");
				return 0;
			} else if (op->rc == op->fd) {
				/*trying to add the same fd; shall continue*/
				LM_CRIT("You are trying to replace the old fd with the same "
					"fd! Will act as in ASYNC_CONTINUE!\n");
				return 0;
			}

			/* if there was a file descriptor, remove it from the reactor */
			if (valid_async_fd(op->fd))
				reactor_del_reader(op->fd, -1, IO_FD_CLOSING);
			op->fd = op->rc;

			/* insert the new fd inside the reactor, for the time left */
			timeout = op->expires ? seconds_left(op->expires) : 0;
			if (reactor_add_reader_with_timeout( op->fd, F_SCRIPT_ASYNC,
			RCT_PRIO_ASYNC, timeout, (void*)&op->async)<0) {
				LM_ERR("failed to add async FD to reactor -> "
					"act in sync mode\n");
				op->state = ASYNC_OP_BLOCKING;
				wait_async_ops(g, msg);
				return 1;
			}
			return 0;

		default:
			if (valid_async_fd(op->fd)) {
				/* remove from reactor, we are done */
				reactor_del_reader(op->fd, -1, IO_FD_CLOSING);
				if (status == ASYNC_DONE_CLOSE_FD)
					close(op->fd);
			}
	}

	complete_async_op(g, op, was_timeout);
	return 1;
}


/* Resumes an operation on behalf of a suspended request */
static void resume_group_request(struct _async_group *g, struct async_op *op,
															int was_timeout)
{
	static struct sip_msg faked_req;
	const struct _async_group *old_group;
	struct cell *t = g->req.t;
	struct async_req_env env;

	if (async_enter_request( &g->req, &faked_req, &env) < 0) {
		/* the reactor will trigger us again if there is something to read,
		 * but the timeout has to be explicitly set again */
		if (was_timeout && valid_async_fd(op->fd)) {
			reactor_del_reader(op->fd, -1, 0);
			if (reactor_add_reader_with_timeout( op->fd, F_SCRIPT_ASYNC,
			RCT_PRIO_ASYNC, 1, (void*)&op->async)<0)
				LM_ERR("failed to add back the async FD to reactor\n");
		}
		return;
	}

	profiling_proc_enter( LEVEL_SIP,
		sss_merge256( op->async.resume_f_name, " -> ",
			g->req.resume_route->name.s),
		0 );

	if (resume_async_op(g, op, &faked_req, was_timeout)) {
		if (g->pending) {
			/* the message is re-built for each function, so save whatever
			 * changes this one did, for the others and for the resume route */
			LOCK_REPLIES(t);
			update_cloned_msg_from_msg( t->uas.request, &faked_req);
			UNLOCK_REPLIES(t);
		} else {
			set_group_status(g);
			old_group = set_active_group(g);
			async_run_request_route( &g->req, &faked_req);
			active_group = old_group;

			/* no need for the group anymore */
			free_async_group(g);

			async_free_processing_ctx();
		}
	}

	async_leave_request( t, &faked_req, &env);

	profiling_proc_exit( LEVEL_SIP, "async-cfg group resume handler", 0 );
}


/* Resumes an operation on behalf of a suspended reply */
static void resume_group_reply(struct _async_group *g, struct async_op *op,
															int was_timeout)
{
	const struct _async_group *old_group;
	struct sip_msg *reply = g->req.reply;
	struct cell *t = g->req.t;
	struct async_rpl_env env;
	enum async_rpl_action action;

	async_enter_reply( &g->req, &env);

	profiling_proc_enter( LEVEL_SIP,
		sss_merge256( op->async.resume_f_name, " -> ",
			g->req.resume_route->name.s),
		0 );

	/* the function may set AVPs in transaction, so protect them from the
	 * other replies of this transaction */
	LOCK_REPLIES(t);

	if (!resume_async_op(g, op, reply, was_timeout) || g->pending) {
		/* The copy of the reply is used only by this group, so the changes
		 * done by this function are simply kept there */
		UNLOCK_REPLIES(t);
		_tm_branch_index = 0;
		goto done;
	}

	/* from now on, same locking as when not suspending the reply */
	if (!onreply_avp_mode)
		UNLOCK_REPLIES(t);

	set_group_status(g);
	old_group = set_active_group(g);
	action = async_run_reply_routes( &g->req, &env);
	active_group = old_group;

	async_finish_reply( &g->req, &env, action);

	/* no need for the group anymore */
	free_async_group(g);

	async_free_processing_ctx();

done:
	async_leave_reply( &env);

	profiling_proc_exit( LEVEL_SIP, "async-cfg group resume handler", 0 );
}


/* The function was completed after all, but its group was already reported to
 * the script (see t_handle_async_group()) and nobody waits for it anymore. So,
 * only let it clean up after itself, by discarding whatever it returns */
static void discard_async_op(struct _async_group *g, struct async_op *op,
															int was_timeout)
{
	struct usr_avp *avps = NULL, **bk_avps;
	struct sip_msg *msg;
	int status;

	LM_DBG("discarding the results of async function <%s>\n", op->acmd->name);

	msg = get_dummy_sip_msg();
	if (msg == NULL) {
		LM_ERR("no more memory\n");
		return;
	}

	bk_avps = set_avp_list(&avps);
	status = call_async_op(op, msg, was_timeout);
	set_avp_list(bk_avps);

	destroy_avp_list(&avps);
	release_dummy_sip_msg(msg);

	if (status == ASYNC_CONTINUE)
		return;

	complete_async_op(g, op, was_timeout);
	if (g->pending == 0)
		free_async_group(g);
}


/* function triggered when one of the operations of a group has to be resumed;
 * @param is the generic async context of the operation
 */
int t_resume_async_group(int fd, void *param, int was_timeout)
{
	struct async_op *op = (struct async_op *)param;
	struct _async_group *g = op->async.group;

	if (op->state != ASYNC_OP_PENDING) {
		LM_DBG("resuming a completed async function -> silent discard\n");
		return 0;
	}

	/* not suspended ? */
	if (g->req.t == NULL) {
		discard_async_op(g, op, was_timeout);
		return 0;
	}

	if (current_processing_ctx) {
		LM_CRIT("BUG - a context is already set (%p), overwriting it...\n",
		        current_processing_ctx);
		set_global_context(NULL);
	}

	LM_DBG("resuming op %d of group %p on fd %d, transaction %p\n",
		(int)(op - g->ops), g, fd, g->req.t);

	if (g->req.reply)
		resume_group_reply(g, op, was_timeout);
	else
		resume_group_request(g, op, was_timeout);

	return 0;
}


/******** $async_group_result(status), $async_group_result(index.rc) *********/

/* the parsed name: the status or, starting from ASYNC_GROUP_NAME_RC, the index
 * of a function; 0 stands for no name at all */
#define ASYNC_GROUP_NAME_STATUS 1
#define ASYNC_GROUP_NAME_RC     2

int pv_parse_async_group_name(pv_spec_p sp, const str *in)
{
	str idx;
	unsigned int n;

	if (!sp || !in || !in->s || in->len <= 0)
		return -1;

	if (str_match(in, _str("status"))) {
		sp->pvp.pvn.u.isname.name.n = ASYNC_GROUP_NAME_STATUS;
	} else {
		idx = *in;
		idx.len -= 3;
		if (idx.len <= 0 || memcmp(idx.s + idx.len, ".rc", 3) != 0 ||
		str2int(&idx, &n) < 0 || n > INT_MAX - ASYNC_GROUP_NAME_RC) {
			LM_ERR("invalid name <%.*s>, expected \"status\" or "
				"\"<index>.rc\"\n", in->len, in->s);
			return -1;
		}
		sp->pvp.pvn.u.isname.name.n = ASYNC_GROUP_NAME_RC + (int)n;
	}

	sp->pvp.pvn.type = PV_NAME_INTSTR;
	sp->pvp.pvn.u.isname.type = 0;

	return 0;
}


/* run for each usage of the variable, after parsing its name (if any) */
int pv_check_async_group_name(pv_spec_p sp, int param)
{
	if (sp->pvp.pvn.u.isname.name.n == 0) {
		LM_ERR("the name is missing, use $async_group_result(status) or "
			"$async_group_result(<index>.rc)\n");
		return -1;
	}

	return 0;
}


int pv_get_async_group(struct sip_msg *msg, pv_param_t *param,
															pv_value_t *res)
{
	const struct _async_group *g = active_group;
	const str_const *name;
	str s;
	int n;

	if (!msg || !param || !res)
		return -1;

	/* only available in the resume route of a group */
	if (!g)
		return pv_get_null(msg, param, res);

	n = param->pvn.u.isname.name.n;

	if (n == ASYNC_GROUP_NAME_STATUS) {
		name = &async_group_status_names[g->status];
		s.s = (char *)name->s;
		s.len = name->len;
		return pv_get_strval(msg, param, res, &s);
	}

	if (g->status == ASYNC_GROUP_ERROR)
		return pv_get_sintval(msg, param, res, -1);

	n -= ASYNC_GROUP_NAME_RC;
	if (n >= g->size) {
		/* never let this pass as a success */
		LM_ERR("there is no function %d in this group, only %d (starting "
			"from 0)\n", n, g->size);
		return pv_get_sintval(msg, param, res, -1);
	}

	return pv_get_sintval(msg, param, res, g->ops[n].rc);
}
