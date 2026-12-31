find_package(GTest REQUIRED)
include(GoogleTest)

# One ctest entry per GoogleTest test, named Suite.test, each in its own
# process; the binaries also run whole (--gtest_filter selects tests).
# Discovery runs a binary with --gtest_list_tests when ctest starts.
macro(ut name source lib)
  add_executable(${name} ${source})
  target_link_libraries(${name} PRIVATE ${lib} GTest::gtest_main)
  gtest_discover_tests(${name}
    DISCOVERY_MODE PRE_TEST
    DISCOVERY_TIMEOUT 60
    XML_OUTPUT_DIR ${CMAKE_CURRENT_BINARY_DIR}/xml
    PROPERTIES LABELS unit)
endmacro()

if (GTest_FOUND)
ut(test_raft test_raft.cpp miniraft)
ut(test_quorum test_quorum.cpp miniraft)
ut(test_configuration test_configuration.cpp miniraft)
ut(test_correctness test_correctness.cpp miniraft)
ut(test_forwarding test_forwarding.cpp miniraft)
ut(test_streams test_streams.cpp miniraft)
ut(test_message_safety test_message_safety.cpp miniraft)
ut(test_idempotency test_idempotency.cpp miniraft)
ut(test_idempotent_client test_idempotent_client.cpp miniraft)
ut(test_idempotent_kv "test_idempotent_kv.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp;../examples/idempotent_kv_rsm.cpp" miniraft)
ut(test_rpc_validation test_rpc_validation.cpp miniraft)
ut(test_app_payloads "test_app_payloads.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_snapshots "test_snapshots.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_compaction "test_compaction.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_learners "test_learners.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_kv_revisions "test_kv_revisions.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_kv_leases "test_kv_leases.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
ut(test_kv_watches "test_kv_watches.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft)
find_package(SQLite3 QUIET)
if(SQLite3_FOUND)
ut(test_sql_payloads "test_sql_payloads.cpp;../examples/sql_rsm.cpp" miniraft)
target_link_libraries(test_sql_payloads PRIVATE SQLite::SQLite3)
endif()
ut(test_persist_recovery test_persist_recovery.cpp miniraft)
ut(test_simulation test_simulation.cpp miniraft)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
ut(test_durable "test_durable.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp;../examples/idempotent_kv_rsm.cpp" miniraft)
ut(test_durable_idempotent_client test_durable_idempotent_client.cpp miniraft)
add_executable(test_durable_voter_binding_cli test_durable_voter_binding_cli.cpp)
target_link_libraries(test_durable_voter_binding_cli PRIVATE miniraft)
add_test(NAME test_durable_voter_binding_cli COMMAND $<TARGET_FILE:test_durable_voter_binding_cli>
  $<TARGET_FILE:miniraft-migrate-disk-state>)
set_tests_properties(test_durable_voter_binding_cli PROPERTIES TIMEOUT 20)
endif()
if(MINIRAFT_BUILD_NETWORK)
ut(test_read_write test_read_write.cpp miniraft.net)
ut(test_kv_gateway "test_kv_gateway.cpp;../examples/kv_gateway.cpp;../examples/kv_rsm.cpp;../examples/kv_ops.cpp" miniraft.net)
ut(test_network_frames test_network_frames.cpp miniraft.net)
ut(test_peer_identity test_peer_identity.cpp miniraft.net)
ut(test_node_lifecycle test_node_lifecycle.cpp miniraft.net)
add_test(NAME test_server_rejects_unknown_argument COMMAND $<TARGET_FILE:debug_server> --bogus)
set_tests_properties(test_server_rejects_unknown_argument PROPERTIES TIMEOUT 10
  PASS_REGULAR_EXPRESSION "Unknown or incomplete argument: --bogus")
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
add_test(NAME test_install_package COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/test_install_package.py "${CMAKE_BINARY_DIR}"
  "${CMAKE_COMMAND}" "${CMAKE_MINIMUM_REQUIRED_VERSION}"
  "${CMAKE_CXX_FLAGS}" "${CMAKE_EXE_LINKER_FLAGS}")
# It builds and installs the library, then compiles a consumer: about 50 s
# under the sanitizer job in CI, and growing with the library.
set_tests_properties(test_install_package PROPERTIES TIMEOUT 180)
add_test(NAME test_membership_admin_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_membership_admin.py $<TARGET_FILE:kv>)
set_tests_properties(test_membership_admin_cli PROPERTIES TIMEOUT 60)
add_test(NAME test_kv_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_tls.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_mutual_tls PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_mutual_tls_join COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_tls_join.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_mutual_tls_join PROPERTIES TIMEOUT 180)
add_test(NAME test_kv_move COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_move PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_move_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv> tls)
set_tests_properties(test_kv_move_mutual_tls PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_move_leader COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv> leader)
set_tests_properties(test_kv_move_leader PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_move_leader_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv> leader tls)
set_tests_properties(test_kv_move_leader_mutual_tls PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_move_leader_immediately COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv> immediate)
set_tests_properties(test_kv_move_leader_immediately PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_move_leader_immediately_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_move.py $<TARGET_FILE:kv> immediate tls)
set_tests_properties(test_kv_move_leader_immediately_mutual_tls PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_admin_timeout COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_admin_timeout.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_admin_timeout PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_inbound_budget COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_inbound_budget.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_inbound_budget PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_connection_slots COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_connection_slots.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_connection_slots PROPERTIES TIMEOUT 180 SKIP_RETURN_CODE 77)
add_test(NAME test_kv_admin_lost_reply COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_admin_lost_reply.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_admin_lost_reply PROPERTIES TIMEOUT 180)
add_test(NAME test_kv_lost_storage COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_lost_storage.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_lost_storage PROPERTIES TIMEOUT 300)
add_test(NAME test_sql_membership_admin COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_membership_admin.py $<TARGET_FILE:sql> $<TARGET_FILE:kv>)
set_tests_properties(test_sql_membership_admin PROPERTIES TIMEOUT 120)
add_test(NAME test_sql_membership_admin_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_membership_admin.py $<TARGET_FILE:sql> $<TARGET_FILE:kv> tls)
set_tests_properties(test_sql_membership_admin_mutual_tls PROPERTIES TIMEOUT 180)
add_test(NAME test_sql_membership_admin_hardened COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_membership_admin.py $<TARGET_FILE:sql> $<TARGET_FILE:kv> hardened)
set_tests_properties(test_sql_membership_admin_hardened PROPERTIES TIMEOUT 180)
add_test(NAME test_kv_checkpoints_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_checkpoints.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_checkpoints_cli PROPERTIES TIMEOUT 35)
add_test(NAME test_kv_stop_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_stop.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_stop_cli PROPERTIES TIMEOUT 90)
add_test(NAME test_kv_config_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_config.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_config_cli PROPERTIES TIMEOUT 90)
add_test(NAME test_kv_leases_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_leases.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_leases_cli PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_watches_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_watches.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_watches_cli PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_gateway_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_gateway.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_gateway_cli PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_gateway_latency_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_gateway_latency.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_gateway_latency_cli PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_restart_missing_peer COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_restart_missing_peer.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_restart_missing_peer PROPERTIES TIMEOUT 240)
add_test(NAME test_kv_leader_wait COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_leader_wait.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_leader_wait PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_silent_peer COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_silent_peer.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_silent_peer PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_silent_follower_link COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_silent_peer.py $<TARGET_FILE:kv> follower)
set_tests_properties(test_kv_silent_follower_link PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_silent_peer_freeze COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_silent_peer.py $<TARGET_FILE:kv> freeze)
set_tests_properties(test_kv_silent_peer_freeze PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_transfer COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_transfer.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_transfer PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_gateway_members COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_gateway_members.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_gateway_members PROPERTIES TIMEOUT 240)
add_test(NAME test_kv_snapshot COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_snapshot.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_snapshot PROPERTIES TIMEOUT 120)
add_test(NAME test_kv_gateway_tls_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_kv_gateway_tls.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_gateway_tls_cli PROPERTIES TIMEOUT 120)
# Patroni's own etcd3 client against the gateway; skipped (77) unless this
# Python has Patroni, e.g. -DMINIRAFT_PATRONI_PYTHON=/path/to/venv/bin/python.
set(MINIRAFT_PATRONI_PYTHON "${Python3_EXECUTABLE}" CACHE FILEPATH "Python with Patroni for test_kv_gateway_patroni")
add_test(NAME test_kv_gateway_patroni COMMAND ${MINIRAFT_PATRONI_PYTHON}
  ${CMAKE_CURRENT_SOURCE_DIR}/patroni_kv_gateway.py $<TARGET_FILE:kv>)
set_tests_properties(test_kv_gateway_patroni PROPERTIES TIMEOUT 300 SKIP_RETURN_CODE 77)
add_test(NAME test_kv_gateway_patroni_tls COMMAND ${MINIRAFT_PATRONI_PYTHON}
  ${CMAKE_CURRENT_SOURCE_DIR}/patroni_kv_gateway.py $<TARGET_FILE:kv> --tls)
set_tests_properties(test_kv_gateway_patroni_tls PROPERTIES TIMEOUT 300 SKIP_RETURN_CODE 77)
add_test(NAME test_idempotent_kv_client_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_idempotent_kv_client.py $<TARGET_FILE:kv>)
set_tests_properties(test_idempotent_kv_client_cli PROPERTIES TIMEOUT 45)
add_test(NAME test_install_snapshot_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_install_snapshot.py $<TARGET_FILE:kv>)
set_tests_properties(test_install_snapshot_cli PROPERTIES TIMEOUT 120)
add_test(NAME test_learner_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_install_snapshot.py $<TARGET_FILE:kv> learner)
set_tests_properties(test_learner_cli PROPERTIES TIMEOUT 120)
if(SQLite3_FOUND)
add_test(NAME test_sql_snapshots_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_snapshots.py $<TARGET_FILE:sql>)
set_tests_properties(test_sql_snapshots_cli PROPERTIES TIMEOUT 60)
add_test(NAME test_sql_mutual_tls COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_tls.py $<TARGET_FILE:sql>)
set_tests_properties(test_sql_mutual_tls PROPERTIES TIMEOUT 120)
add_test(NAME test_sql_certificate_outage_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_certificate_outage.py $<TARGET_FILE:sql>)
set_tests_properties(test_sql_certificate_outage_cli PROPERTIES TIMEOUT 180)
add_test(NAME test_sql_busy_retry_cli COMMAND ${Python3_EXECUTABLE}
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_sql_busy_retry.py $<TARGET_FILE:sql>)
set_tests_properties(test_sql_busy_retry_cli PROPERTIES TIMEOUT 60)
endif()
endif()
endif()
endif()
endif ()

# The large-snapshot benchmark on a 1 MiB image, so it keeps building and
# completing a capture, transfer and install in both storage modes.
if(TARGET large_snapshot_bench)
add_test(NAME test_large_snapshot_bench COMMAND large_snapshot_bench
  --workdir ${CMAKE_CURRENT_BINARY_DIR}/large-snapshot-bench --sizes-mib 1 --rtt-ms 0)
set_tests_properties(test_large_snapshot_bench PROPERTIES TIMEOUT 120)
endif()

# Text hygiene: the checker rejects invisible and reordering characters, and the
# tracked files of this repository contain none. Skipped (exit 3) outside a git checkout.
# Finds Python itself: the lookup above is skipped when networking is not built.
find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
add_test(NAME test_check_text COMMAND ${Python3_EXECUTABLE} -I
  ${CMAKE_CURRENT_SOURCE_DIR}/smoke_check_text.py ${PROJECT_SOURCE_DIR}/tools/check_text.py)
set_tests_properties(test_check_text PROPERTIES TIMEOUT 60)
add_test(NAME test_repository_text COMMAND ${Python3_EXECUTABLE} -I
  ${PROJECT_SOURCE_DIR}/tools/check_text.py --root ${PROJECT_SOURCE_DIR})
set_tests_properties(test_repository_text PROPERTIES TIMEOUT 60 SKIP_RETURN_CODE 3)
endif()
