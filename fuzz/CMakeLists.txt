# libFuzzer targets for code that reads peer-controlled bytes. Configure with
# clang and instrument the library too, for example:
#   CXX=clang++ cmake -S . -B build/fuzz -DMINIRAFT_BUILD_FUZZERS=ON \
#     -DCMAKE_CXX_FLAGS="-fsanitize=fuzzer-no-link,address,undefined"
#   cmake --build build/fuzz --target fuzzers
#   build/fuzz/fuzz/fuzz_make_seeds build/fuzz/corpus
#   build/fuzz/fuzz/fuzz_install_snapshot build/fuzz/corpus/install_snapshot -max_total_time=60
# See docs/fuzzing.md.
if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  message(FATAL_ERROR "MINIRAFT_BUILD_FUZZERS needs clang (libFuzzer)")
endif()

add_custom_target(fuzzers)
macro(miniraft_fuzzer name lib)
  add_executable(${name} ${name}.cpp)
  target_link_libraries(${name} PRIVATE ${lib})
  target_compile_options(${name} PRIVATE -fsanitize=fuzzer)
  target_link_options(${name} PRIVATE -fsanitize=fuzzer)
  add_dependencies(fuzzers ${name})
endmacro()

miniraft_fuzzer(fuzz_snapshot_decode miniraft)
miniraft_fuzzer(fuzz_configuration_entry miniraft)
miniraft_fuzzer(fuzz_install_snapshot miniraft)
if(MINIRAFT_BUILD_NETWORK)
  miniraft_fuzzer(fuzz_message_reader miniraft.net)
endif()

# Seed inputs: valid images and records of each kind, for the corpora.
add_executable(fuzz_make_seeds make_seeds.cpp)
target_link_libraries(fuzz_make_seeds PRIVATE miniraft)
add_dependencies(fuzzers fuzz_make_seeds)
