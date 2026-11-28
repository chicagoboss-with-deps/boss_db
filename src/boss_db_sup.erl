-module(boss_db_sup).
-author('emmiller@gmail.com').

-behaviour(supervisor).

-export([start_link/0, start_link/1]).

-export([init/1]).

-export([pool_args/1]).

%% Pool sizing.
%%
%% The pool is a fixed set of workers; each worker keeps its database connection(s) open.
%% Overflow workers are off by default: poolboy dismisses a worker on check-in whenever the
%% pool is in overflow and nobody is waiting, and every dismissal closes a database connection
%% that the next check-out has to open again. A pool that is busier than `size' therefore
%% connects and disconnects continuously (measured with the MongoDB adapter: about 125
%% connects per second with the old 5 + 10 setting), which is slow and can exhaust the
%% client's ephemeral ports.
%%
%% Both values can be set in the start options, under either name:
%%   {size, N}          or {db_pool_size, N}           workers kept open (default 30)
%%   {max_overflow, N}  or {db_pool_max_overflow, N}   temporary extra workers (default 0)
-define(DEFAULT_POOL_SIZE, 30).
-define(DEFAULT_POOL_MAX_OVERFLOW, 0).

start_link() ->
    start_link([]).

start_link(StartArgs) ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, StartArgs).

init(StartArgs) ->
    PoolSpec = {db_controller, {poolboy, start_link, [pool_args(StartArgs)]}, permanent, 2000, worker, [poolboy]},
    {ok, {{one_for_one, 10, 10}, [PoolSpec]}}.

%% @doc The argument list for poolboy: the start options (poolboy hands them to every worker)
%% without the sizing keys, followed by the pool's own settings.
pool_args(StartArgs) ->
    Size = pool_option([size, db_pool_size], StartArgs, ?DEFAULT_POOL_SIZE),
    MaxOverflow = pool_option([max_overflow, db_pool_max_overflow], StartArgs, ?DEFAULT_POOL_MAX_OVERFLOW),
    WorkerArgs = [Arg || Arg <- StartArgs, not is_sizing_option(Arg)],
    WorkerArgs ++ [{name, {local, boss_db_pool}},
                   {worker_module, boss_db_controller},
                   {size, Size}, {max_overflow, MaxOverflow}].

pool_option([], _StartArgs, Default) ->
    Default;
pool_option([Key | Keys], StartArgs, Default) ->
    case proplists:get_value(Key, StartArgs) of
        N when is_integer(N), N >= 0 -> N;
        _ -> pool_option(Keys, StartArgs, Default)
    end.

is_sizing_option({Key, _}) ->
    lists:member(Key, [size, max_overflow, db_pool_size, db_pool_max_overflow]);
is_sizing_option(_) ->
    false.
