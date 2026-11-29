-module(boss_pool).
-export([call/2, call/3]).

%% The worker goes back to the pool however the call ends. poolboy takes a worker back by
%% itself only when the process that checked it out dies, so a caller that catches a timeout
%% or an exit from the call (and lives on) would otherwise keep the worker for good.
call(Pool, Msg) ->
    Worker = poolboy:checkout(Pool),
    try
        gen_server:call(Worker, Msg)
    after
        poolboy:checkin(Pool, Worker)
    end.

call(Pool, Msg, Timeout) ->
    Worker = poolboy:checkout(Pool, true, Timeout),
    try
        gen_server:call(Worker, Msg, Timeout)
    after
        poolboy:checkin(Pool, Worker)
    end.
