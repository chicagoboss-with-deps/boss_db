-module(boss_record_lib_test).
-include_lib("proper/include/proper.hrl").
-include_lib("eunit/include/eunit.hrl").

% Placeholder for now

%% This module stands in for a model: models export attribute_names/1.
-export([attribute_names/1]).
attribute_names(_Record) -> [id].

ensure_loaded_accepts_models_only_test() ->
    ?assert(boss_record_lib:ensure_loaded(?MODULE)),
    ?assertNot(boss_record_lib:ensure_loaded(lists)),
    ?assertNot(boss_record_lib:ensure_loaded(boss_record_lib_test_no_such_module)).

ensure_loaded_does_not_wait_for_the_code_server_test() ->
    %% Load everything the check uses, then make the code server unresponsive.
    true = boss_record_lib:ensure_loaded(?MODULE),
    Self = self(),
    sys:suspend(code_server),
    try
        spawn(fun() -> Self ! {loaded, boss_record_lib:ensure_loaded(?MODULE)} end),
        Result = receive {loaded, R} -> R after 1000 -> waited_for_the_code_server end,
        ?assertEqual(true, Result)
    after
        sys:resume(code_server)
    end.
