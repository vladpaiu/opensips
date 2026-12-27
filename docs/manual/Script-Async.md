---
title: "Asynchronous Statements"
description: "Asynchronous statements are one of the key features of OpenSIPS. One of the main reasons to use them is that they allow the performance of the OpenSIPS s..."
---

## Description

The ability to run various script functions in an asynchronous way is a key performance feature of OpenSIPS. This async handling allows the OpenSIPS script performance to scale with a high number of requests per second even when doing blocking, time consuming I/O operations such as DB queries, exec commands or HTTP queries.

When it comes to scaling, the usage of the asynchronous *suspend-resume* logic instead of forking a large number of processes, has the advantage of optimizing the usage of system resources. By requiring less processes to complete the same amount of work in the same amount of time, process context switching is minimized and overall CPU usage is improved. Less processes will also eat up less system memory.

## async() statement

The **async()** statement of the OpenSIPS script can be used in situations where the script writer both needs to perform blocking I/O and also depends on the result of this operation. Some example scenarios:

* fetch SIP authentication data from a database
* perform an HTTP/REST query and act upon its result
* pause script execution for X seconds
* execute an external script and use its result

Not all the script functions may be executed in combination with the **async()** statement - each OpenSIPS module exposes a dedicated set of script functions to be used in async mode. For this, check the [module's documentation](Modules.md).

### Requirements

The **async()** statement depends on the transaction module ([**TM**](../../modules/tm/README.md)) - it must be loaded. The SIP transaction will be automatically and transparently created when an async operation is started, if necessary. This transaction contains all the necessary information to suspend script execution (e.g. it stores the updated SIP message, along with all `$avp` variables).

### Script syntax and usage

Usage is straightforward: if your blocking function supports asynchronous mode (read the module documentation for this), then you can just throw it in the following function call:
```opensips

async(blocking_function(...), resume_route [,timeout]);

```
*Note that resume_route must be a **[simple route](Script-Routes.md#route)***.


Because the **async()** statement is *serial with script execution* (see below), the script will be immediately halted when calling it, so any code placed after the async() call will be ignored! The current OpenSIPS worker will launch the asynchronous operation, after which it will continue to process other pending tasks (queued SIP messages, timer jobs or possibly other async operations!). As soon as all data is available, it will run the `resume_route` - thus resuming script execution with a minimum of idle time.

The return code of the function executed in async mode is available in the very beginning of the `resume_route` in the `$rc` or `$retcode` variable. Also, all output parameters (variables in function parameters used to carry output values) will be available in `resume_route`.

The optional 'timeout' parameter is to control for how long the script should wait for the blocking function to complete (independently from its implementation). If the blocking I/O is not completed before the given timeout, the async layer will force the function to complete (with timeout) its I/O and to resume the script.


```opensips

route
{
    /* preparation code */
    ...
    async( sql_query("SELECT credit FROM users WHERE uid='$avp(uid)'", "$avp(credit)"), resume_credit);
    /* script execution is paused right away! */
}

route [resume_credit]
{
    if ($rc < 0) {
        xlog("error $rc in avp_db_query()\n");
        exit;
    }

    xlog("Credit of user $avp(uid) is $avp(credit)\n");
    ...
    t_relay();
}

```


> [!IMPORTANT]
> Not all variables are preserved after an **async()** execution. Only some are inherited in the `resume_route`:
>
> * **all `$avp` variables**
> * **all changes in current SIP message**


## async_group() statement

The **async_group()** statement starts several asynchronous functions at the same time, on behalf of the same SIP message, and resumes the script only once, after **all** of them are completed. It is useful when a routing decision needs several independent results: instead of adding up the duration of each operation (as when chaining **async()** calls), the script waits only for the slowest one.

It has the same requirements as **async()**: the [**TM**](../../modules/tm/README.md) module must be loaded and the transaction is automatically created, if necessary.

### Script syntax and usage

```opensips

async_group(resume_route [,timeout]) {
    blocking_function1(...);
    blocking_function2(...);
    ...
}

```

* *resume_route* - a [simple route](Script-Routes.md#route), to be run once, after all the functions are completed. As for **async()**, the current route ends here and any code placed after the **async_group()** block is ignored.
* *timeout* - optional, how long to wait for the whole group, in **seconds** (the same unit as for **async()**). The functions not completed in time are forced to complete, with failure.

The functions are the ones available for **async()**. They are started in the given order and they may complete in any order.

```opensips

route[CHECK_CALL] {
    # initial INVITE, with SDP
    async_group(DECIDE, 2) {
        sql_query("SELECT status FROM accounts WHERE id='$(avp(id){s.escape.common})'", "$avp(status)");
        rtpengine_offer();
        rest_get("$avp(url)", $avp(body), , $avp(code));
    }
}

route[DECIDE] {
    # a function failed or was too slow, or the HTTP server returned an error
    if ($async_group_result(status) != "complete" || $avp(code) != 200) {
        rtpengine_delete();
        t_reply(503, "Service Unavailable");
        exit;
    }
    # the query was successful, but there is no such account
    if ($async_group_result(0.rc) == -2) {
        rtpengine_delete();
        t_reply(403, "Forbidden");
        exit;
    }
    ...
    # the relay also fails if the call was canceled in the meantime
    if (!t_relay())
        rtpengine_delete();
    exit;
}

```

The results are available in the *resume_route*, via the [**$async_group_result**](../../modules/tm/README.md#async_group_resultname) variable:

* **$async_group_result(status)** - the outcome of the whole group:
  * *complete* - all the functions were successful.
  * *failed* - all the functions were completed, but at least one of them failed.
  * *deadline* - at least one of the functions was not completed in time.
  * *error* - the group could not be started at all.
* **$async_group_result(N.rc)** - the return code of the N-th function of the group, starting with 0, in the order used in the script. If there is no such function, an error is logged and the value is -1.

The **$rc** variable is 1 if the status is *complete* and -1 otherwise.

A function failed if its return code is negative, with a single exception: the -2 returned by *sql_query()* and *sql_query_one()* when the query was successful, but there are no rows to return (always the case for INSERT, UPDATE or DELETE). Such a query does not change the status of the group, but its return code is still -2. Also, keep in mind that *rest_get()* is successful no matter the HTTP status code of the response, so check the code too.

> [!IMPORTANT]
> * the output parameters of the functions must be **$avp** variables, a different one for each output. Any other type of variable is rejected when loading the script.
> * the functions must not depend on each other's results, as all of them are started before any result is available.
> * the changes done by the functions over the SIP message (like the new SDP set by *rtpengine_offer()*) are preserved.
> * a CANCEL received in the meantime does not prevent the *resume_route* from running, exactly as for **async()**. See *t_was_cancelled()*.
> * when used for a SIP reply, the **$avp** variables set by the *onreply_route* before the group are available in the *resume_route* only if [onreply_avp_mode](../../modules/tm/README.md#onreply_avp_mode-integer) is enabled, exactly as for **async()**. The ones set by the functions of the group are always available.

### HTTP headers and TLS domains

The *rest_append_hf()* and *rest_init_client_tls()* functions of the [rest_client](../../modules/rest_client/README.md) module only prepare the next HTTP request. In order to have them applied to the proper request, place them inside the group, right before the function they are for:

```opensips

async_group(DECIDE, 2) {
    rest_append_hf("X-Api-Key: key1");
    rest_get("$avp(url1)", $avp(body1), , $avp(code1));

    rest_append_hf("X-Api-Key: key2");
    rest_get("$avp(url2)", $avp(body2), , $avp(code2));
}

```

As they are not asynchronous functions, they are not counted by **$async_group_result(N.rc)**: in this example, *0.rc* and *1.rc* are the return codes of the two *rest_get()*. No other regular functions are accepted inside a group. If called before the group, they are applied only to its first HTTP request.

### Limitations

* the OpenSIPS worker is free to handle other traffic while waiting only for the groups started from *request_route* or from the *onreply_route* blocks armed with *t_on_reply()*. In any other route (like *failure_route*, *branch_route* or the global *onreply_route*) and for the end-to-end ACKs, the functions still run in parallel, but the worker waits for them. Here, the functions waiting for an event, like *wait_for_event()*, always fail.
* *rtpengine_offer()* and *rtpengine_answer()* - only one of them may be used in a group. The same goes for *cgrates_auth()* and *cgrates_cmd()*.
* *ldap_search()*, *aka_www_challenge()* and *aka_proxy_challenge()* cannot be used in a group.
* the timeout has no effect for the functions without support for timeouts (an error is logged when starting them), nor for the ones with their own timeout, like *wait_for_event()*.
* as with **async()**, some functions may block while connecting to their server. It is better to have them (like *rest_get()*) as last in the group, so that the others are already in progress.
* a group needs a connection / transfer for each of its functions, so consider increasing limits like [db_max_async_connections](Script-CoreParameters.md) or *max_async_transfers* (rest_client module).


## launch() statement

The **launch()** statement of the OpenSIPS script can be used in situations where the script writer needs to perform blocking I/O, but does not depend on the result of this operation in order to continue the current SIP routing decision flow. Some example scenarios:

* execute an external push notification trigger
* push data into a custom database (e.g. call statistics, CDRs, etc.)
* notify an HTTP service of the occurrence of an event (e.g. SIP traffic pattern, fraud detection, etc.)

Basically, the **launch()** statement acts as a *parallel asynchronous operation* - the I/O operation is only launched from the script, but its execution may happen in parallel in a totally different OpenSIPS process/worker.

The **launch()** statement comes with no additional module dependencies, being provided by the OpenSIPS core.

### Script syntax and usage

Similarly to the **async()** statement, if your blocking function supports asynchronous mode (read the [module's documentation](Modules.md) for this), then you can just throw it in the following function calls:
```opensips

launch(blocking_function(...));
or
launch(blocking_function(...), report_route);
route[report_route] {}
or
launch(blocking_function(...), report_route, "Something with $var(xx) to be passed to report route");
route[report_route] {
   xlog("received as input the <$param(1)> string\n");
}

```
*Note that report_route must be a **[simple route](Script-Routes.md#route)***.


The **launch()** statement is both asynchronous and parallel with the script execution that follows it (see below). Note how the `report_route` can be omitted, as script execution does not depend on it. This route may be triggered at any of the following points in time:

* right before the next code line following the **launch()** call
* during the routing of the current SIP message
* after the routing of the current SIP message


The return code of the function executed in async mode is available in the very beginning of the `report_route` in the `$rc` or `$retcode` variable. Also, only the output parameters (variables in function parameters used to carry output values) will be available inside this route.


```opensips

route
{
    /* preparation code */
    ...

    # send a push notification asynchronously, in parallel
    launch(exec("/usr/local/bin/send-google-pn.py"), pn_counter);
    t_relay();
}

route [pn_counter]
{
    if ($rc < 0) {
        xlog("error $rc in pn script!\n");
        update_stat("pn-failure", "1");
        exit;
    }

    update_stat("pn-success", "1");
}

```

> [!IMPORTANT]
> The only data available after a **launch()** execution in the `report_route` is:
>
> * output variables set by the async function
> * the text parameter passed to the **launch()** statement


## Limitations

### Async Engine Compatibility

The async engine is heavily dependent on non-blocking I/O features exposed by the underlying libraries -- a blocking I/O operation, such as an HTTP or an SQL query can only be made asynchronous if the library additionally provides both:

* a non-blocking equivalent of the same, originally blocking function
* after the non-blocking equivalent function is launched, the library must also provide a mechanism to extract a valid Linux file descriptor corresponding to the data transfer operation that has just been launched.  The OpenSIPS async engine will poll on this fd, and will trigger internal state updates each time new data is available.  When the blocking operation is finished, the `resume_route` gets called, and the async operation is finalized.


### TCP Connect Issues

Although they provide async functionality, some libraries only do this for the "transfer" part of the I/O operation, and NOT the initial TCP connect.  Consequently, on some corner-case scenarios (e.g. the TCP connect hangs due to an unresponsive server, an in-between firewall which drops packets instead of rejecting them, etc.) the async operation may actually block!


Examples of modules which are affected by this limitation:

* rest_client - although it reuses TCP connections on further requests, libcurl will block until a TCP connection is established from a given OpenSIPS worker.  Should these TCP connects ever hang, so will the corresponding OpenSIPS worker.

* db_mysql - similar to rest_client: although it reuses DB connections heavily, establishing each connection is a blocking operation, and cannot be made async due to the nature of the library.

**Mitigation**: depending on your specific setup, you may be severely impacted by these blocking TCP connects or hardly at all.  For the former case, we suggest forking external processes responsible for your blocking operations, and invoking them asynchronously, using constructs such as:

```opensips
 async(exec("curl my_host", $var(response_body)), resume_route); 
```

or

```opensips
 async(exec("mysql-query 'SELECT * FROM subscriber...'", $var(result_row)), resume_route); 
```

### Allowed Routes

Since the **async** operations are tightly coupled with the transactional engine, they can only be performed in routes where a SIP transaction is present and is awaiting completion:

* request_route
* onreply_route

If a SIP reply has both a per branch and a global *onreply_route* (see [t_on_reply()](Script-Routes.md#onreply_route)) and the per branch one starts an async operation, the global one is run only after the *resume_route*.

On the other hand, the **launch** statement should work from **any route**, as it is not dependent on the underlying SIP transaction.
