-module(boss_db_adapter_mongodb_decode_test).
-include_lib("eunit/include/eunit.hrl").

%% This module doubles as a model, shaped like the ones boss_record_compiler generates:
%% new/6 plus the introspection functions, which take the record as their last argument.
-export([new/6, attribute_names/1, attribute_types/1, belongs_to_types/1]).

-define(A, boss_db_adapter_mongodb).

new(Id, Name, Count, CreatedAt, OwnerId, NetworkId) ->
    {?MODULE, Id, Name, Count, CreatedAt, OwnerId, NetworkId}.
attribute_names(_Record) -> [id, name, count, created_at, owner_id, network_id].
%% Attributes without a declared type are passed through; a typed attribute must be present.
attribute_types(_Record) -> [{count, integer}, {created_at, datetime}].
belongs_to_types(_Record) -> [{owner, usr}].   % network_id has no belongs_to: its own name is the type

oid(N) -> {<<N:96>>}.
hex(N) -> lists:flatten(io_lib:format("~24.16.0b", [N])).

doc() ->
    {'_id', oid(1), name, <<"Main">>, count, <<"7">>, created_at, {1500, 0, 0},
     owner_id, oid(2), network_id, oid(3)}.

decodes_every_kind_of_attribute_test() ->
    Decode = ?A:record_decoder(?MODULE),
    ?assertEqual({?MODULE, "boss_db_adapter_mongodb_decode_test-" ++ hex(1), <<"Main">>, 7,
                  calendar:now_to_datetime({1500, 0, 0}), "usr-" ++ hex(2), "network-" ++ hex(3)},
                 Decode(doc())).

missing_fields_become_undefined_test() ->
    Decode = ?A:record_decoder(?MODULE),
    ?assertEqual({?MODULE, "boss_db_adapter_mongodb_decode_test-" ++ hex(1), undefined, 7,
                  calendar:now_to_datetime({1500, 0, 0}), undefined, undefined},
                 Decode({'_id', oid(1), count, 7, created_at, {1500, 0, 0}})).

one_decoder_serves_many_documents_test() ->
    Docs = [setelement(2, doc(), oid(N)) || N <- lists:seq(1, 50)],
    Records = lists:map(?A:record_decoder(?MODULE), Docs),
    ?assertEqual(Records, [?A:mongo_tuple_to_record(?MODULE, D) || D <- Docs]),
    ?assertEqual(["boss_db_adapter_mongodb_decode_test-" ++ hex(N) || N <- lists:seq(1, 50)],
                 [element(2, R) || R <- Records]).

lists_of_integers_and_empty_lists_keep_their_old_meaning_test() ->
    Decode = ?A:record_decoder(?MODULE),
    R = Decode({'_id', oid(1), name, [1, 2, 3], count, 1, created_at, {1500, 0, 0}, owner_id, []}),
    ?assertEqual({integers, [1, 2, 3]}, element(3, R)),
    ?assertEqual([], element(6, R)).
