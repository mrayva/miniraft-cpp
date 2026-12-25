if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_executable(miniraft-migrate-disk-state migrate_disk_state.cpp)
  target_link_libraries(miniraft-migrate-disk-state PRIVATE miniraft)
endif()

# Large-snapshot baseline (docs/large-snapshot-design.md, phase 1).
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_executable(large_snapshot_bench bench/large_snapshot_bench.cpp ../examples/kv_rsm.cpp ../examples/kv_ops.cpp)
  target_link_libraries(large_snapshot_bench PRIVATE miniraft)
endif()
