-module(boss_db_sup_test).
-include_lib("eunit/include/eunit.hrl").

sizing(Args) ->
    PoolArgs = boss_db_sup:pool_args(Args),
    {proplists:get_all_values(size, PoolArgs), proplists:get_all_values(max_overflow, PoolArgs)}.

defaults_are_a_fixed_pool_without_overflow_test() ->
    ?assertEqual({[30], [0]}, sizing([])),
    ?assertEqual({[30], [0]}, sizing([{db_host, "localhost"}, {adapter, mock}])).

start_options_set_the_size_test() ->
    ?assertEqual({[12], [0]}, sizing([{size, 12}])),
    ?assertEqual({[12], [3]}, sizing([{size, 12}, {max_overflow, 3}])),
    ?assertEqual({[8], [2]}, sizing([{db_pool_size, 8}, {db_pool_max_overflow, 2}])).

size_wins_over_its_alias_test() ->
    ?assertEqual({[7], [0]}, sizing([{db_pool_size, 9}, {size, 7}])).

invalid_values_fall_back_to_the_default_test() ->
    ?assertEqual({[30], [0]}, sizing([{size, many}, {max_overflow, -1}])),
    ?assertEqual({[30], [0]}, sizing([{size, undefined}])).

other_options_reach_the_workers_unchanged_test() ->
    PoolArgs = boss_db_sup:pool_args([{db_host, "db"}, {size, 4}, {db_port, 27017}, {db_pool_max_overflow, 1}]),
    ?assertEqual("db", proplists:get_value(db_host, PoolArgs)),
    ?assertEqual(27017, proplists:get_value(db_port, PoolArgs)),
    ?assertEqual(undefined, proplists:get_value(db_pool_max_overflow, PoolArgs)),
    ?assertEqual({local, boss_db_pool}, proplists:get_value(name, PoolArgs)),
    ?assertEqual(boss_db_controller, proplists:get_value(worker_module, PoolArgs)).
