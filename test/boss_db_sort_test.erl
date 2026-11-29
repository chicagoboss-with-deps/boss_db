-module(boss_db_sort_test).
-include_lib("eunit/include/eunit.hrl").

%% This module is also a stand-in database adapter: find/7 returns the sort it was given.
-export([find/7]).
-behaviour(gen_server).
-export([start_link/1, init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).
find(_Conn, _Type, _Conditions, Max, Skip, Sort, SortOrder) -> [{Sort, SortOrder, Max, Skip}].

-define(M, boss_db_adapter_mongodb).

%% MongoDB selector -----------------------------------------------------------------------

no_order_by_sends_no_sort_test() ->
    C = [{name, 'equals', "a"}],
    ?assertEqual({name, <<"a">>}, ?M:build_query(C, undefined, ascending)),
    ?assertEqual({name, <<"a">>}, ?M:build_query(C, undefined, descending)),
    ?assertEqual({}, ?M:build_query([], undefined, ascending)).

order_by_id_sorts_on_underscore_id_test() ->
    C = [{name, 'equals', "a"}],
    ?assertEqual({'query', {name, <<"a">>}, orderby, {'_id', 1}}, ?M:build_query(C, id, ascending)),
    ?assertEqual({'query', {name, <<"a">>}, orderby, {'_id', -1}}, ?M:build_query(C, id, descending)).

order_by_attribute_is_unchanged_test() ->
    C = [{location_id, 'equals', 3}],
    ?assertEqual({'query', {location_id, 3}, orderby, {creation_time, -1}},
                 ?M:build_query(C, creation_time, descending)),
    ?assertEqual({'query', {}, orderby, {name, 1}}, ?M:build_query([], name, ascending)),
    %% the same selector as before this change for an explicit attribute
    ?assertEqual(?M:build_conditions(C, {creation_time, -1}), ?M:build_query(C, creation_time, descending)).

%% Only the MongoDB adapter is given "no sort"; the others keep the id default -----------

adapter_sort_test() ->
    ?assertEqual(undefined, boss_db_controller:adapter_sort(boss_db_adapter_mongodb, undefined)),
    ?assertEqual(id, boss_db_controller:adapter_sort(boss_db_adapter_mongodb, id)),
    ?assertEqual(id, boss_db_controller:adapter_sort(boss_db_adapter_pgsql, undefined)),
    ?assertEqual(id, boss_db_controller:adapter_sort(boss_db_adapter_mock, undefined)),
    ?assertEqual(name, boss_db_controller:adapter_sort(boss_db_adapter_pgsql, name)).

%% What boss_db's API functions send, through the controller --------------------------------

%% A controller state (record #state in boss_db_controller) in transaction mode, so that
%% boss_db calls the controller in this process, with this module as the adapter.
with_fake_adapter(Fun) ->
    State = {state, connected, 1, undefined, [], ?MODULE, conn, conn, [], dict:new(), false, 0, db, 0},
    erlang:put(boss_db_transaction_info, State),
    try Fun() after erlang:erase(boss_db_transaction_info) end.

api_sorts_test() ->
    with_fake_adapter(fun() ->
        %% no order_by: the non-MongoDB adapter still gets its old default
        ?assertEqual([{id, ascending, all, 0}], boss_db:find(thing, [])),
        ?assertEqual([{id, ascending, 5, 2}], boss_db:find(thing, [], [{limit, 5}, {offset, 2}])),
        ?assertEqual([{name, descending, all, 0}], boss_db:find(thing, [], [{order_by, name}, descending])),
        %% find_first / find_last ask for id order explicitly
        ?assertEqual({id, ascending, 1, 0}, boss_db:find_first(thing)),
        ?assertEqual({id, ascending, 1, 0}, boss_db:find_first(thing, [])),
        ?assertEqual({id, ascending, 1, 0}, boss_db:find_first(thing, [], 5000)),
        ?assertEqual({name, ascending, 1, 0}, boss_db:find_first(thing, [], name)),
        ?assertEqual({id, descending, 1, 0}, boss_db:find_last(thing)),
        ?assertEqual({id, descending, 1, 0}, boss_db:find_last(thing, [])),
        ?assertEqual({id, descending, 1, 0}, boss_db:find_last(thing, [], 5000)),
        ?assertEqual({name, descending, 1, 0}, boss_db:find_last(thing, [], name))
    end).

%% What boss_db:find sends to the pool: a stand-in pool named like boss_db's, whose worker
%% (this module as a gen_server) echoes the message.
start_link(_Args) -> gen_server:start_link(?MODULE, [], []).
init([]) -> {ok, nostate}.
handle_call(Msg, _From, State) -> {reply, {echo, Msg}, State}.
handle_cast(_Msg, State) -> {noreply, State}.
handle_info(_Msg, State) -> {noreply, State}.
terminate(_Reason, _State) -> ok.
code_change(_OldVsn, State, _Extra) -> {ok, State}.

find_message_test_() ->
    {setup,
     fun() -> {ok, Pid} = poolboy:start([{name, {local, boss_db_pool}}, {worker_module, ?MODULE},
                                         {size, 1}, {max_overflow, 0}]), Pid end,
     fun(Pid) -> poolboy:stop(Pid) end,
     [?_assertMatch({echo, {find, thing, [], all, 0, undefined, ascending, []}}, boss_db:find(thing, [])),
      ?_assertMatch({echo, {find, thing, [], 3, 0, undefined, ascending, []}}, boss_db:find(thing, [], [{limit, 3}])),
      ?_assertMatch({echo, {find, thing, [], all, 0, id, descending, []}}, boss_db:find(thing, [], [{order_by, id}, descending])),
      ?_assertMatch({echo, {find, thing, [], all, 0, name, ascending, []}}, boss_db:find(thing, [], [{order_by, name}]))]}.
