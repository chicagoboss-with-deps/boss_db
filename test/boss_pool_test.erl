-module(boss_pool_test).
-include_lib("eunit/include/eunit.hrl").

%% This module is also the pool's worker: a gen_server that answers, sleeps or crashes on request.
-behaviour(gen_server).
-export([start_link/1, init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(POOL, boss_pool_test_pool).

start_link(Args) -> gen_server:start_link(?MODULE, Args, []).
init(_Args) -> {ok, nostate}.
handle_call({sleep, Ms}, _From, State) -> timer:sleep(Ms), {reply, slept, State};
handle_call(crash, _From, _State) -> exit(crashed);
handle_call(Msg, _From, State) -> {reply, {echo, Msg}, State}.
handle_cast(_Msg, State) -> {noreply, State}.
handle_info(_Msg, State) -> {noreply, State}.
terminate(_Reason, _State) -> ok.
code_change(_OldVsn, State, _Extra) -> {ok, State}.

%% One worker and no overflow, so a worker that is not given back blocks every later call.
with_pool(Test) ->
    {setup,
     fun() ->
             {ok, Pid} = poolboy:start([{name, {local, ?POOL}}, {worker_module, ?MODULE},
                                        {size, 1}, {max_overflow, 0}]),
             Pid
     end,
     fun(Pid) -> poolboy:stop(Pid) end,
     Test}.

idle(Timeout) ->
    %% Ready means the one worker is back in the pool and nothing holds it.
    case poolboy:status(?POOL) of
        {ready, 1, 0, 0} -> true;
        _ when Timeout =< 0 -> false;
        _ -> timer:sleep(10), idle(Timeout - 10)
    end.

a_call_returns_the_reply_and_the_worker_test_() ->
    with_pool(fun() ->
        ?assertEqual({echo, hello}, boss_pool:call(?POOL, hello, 1000)),
        ?assertEqual({echo, hello}, boss_pool:call(?POOL, hello)),
        ?assert(idle(1000))
    end).

a_caught_timeout_gives_the_worker_back_test_() ->
    with_pool(fun() ->
        ?assertExit({timeout, _}, boss_pool:call(?POOL, {sleep, 300}, 50)),
        %% The worker finishes its sleep and then serves the next caller.
        ?assert(idle(2000)),
        ?assertEqual({echo, again}, boss_pool:call(?POOL, again, 1000))
    end).

a_caught_worker_crash_leaves_a_usable_pool_test_() ->
    with_pool(fun() ->
        ?assertExit({crashed, _}, boss_pool:call(?POOL, crash, 1000)),
        ?assert(idle(2000)),
        ?assertEqual({echo, again}, boss_pool:call(?POOL, again, 1000))
    end).
