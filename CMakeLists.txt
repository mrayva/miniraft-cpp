cmake_minimum_required(VERSION 3.20)
project(miniraft VERSION 0.1.0 LANGUAGES CXX)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if (EXISTS ${CMAKE_BINARY_DIR}/local.cmake)
include(${CMAKE_BINARY_DIR}/local.cmake)
endif ()

# An unset build type compiles without optimization.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES AND
    CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)
endif()

include(CTest)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
option(MINIRAFT_BUILD_NETWORK "Build coroio networking and examples" ON)
option(MINIRAFT_BUILD_FUZZERS "Build libFuzzer targets (clang)" OFF)
# Source-based coverage (clang): every binary writes a .profraw file named by
# LLVM_PROFILE_FILE. tools/coverage.sh builds with this and makes the report.
option(MINIRAFT_COVERAGE "Instrument for llvm-cov source-based coverage (clang)" OFF)
if(MINIRAFT_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "MINIRAFT_COVERAGE needs clang (set CMAKE_CXX_COMPILER=clang++)")
  endif()
  # Counter relocation lets continuous mode (%c in LLVM_PROFILE_FILE) keep the
  # counters in the mmapped .profraw file, so a server stopped by SIGTERM or
  # SIGKILL (as the smoke tests and the fault harness stop kv) still leaves its
  # profile. Without %c the counters are written only at a clean exit. (Clang
  # 21 and later also spell this -fprofile-continuous.)
  add_compile_options(-fprofile-instr-generate -fcoverage-mapping -mllvm -runtime-counter-relocation)
  add_link_options(-fprofile-instr-generate)
endif()

add_subdirectory(miniraft)
add_subdirectory(tools)
if(MINIRAFT_BUILD_NETWORK)
  add_subdirectory(coroio/coroio)
  # The coroio submodule exposes its source include path directly. Replace that
  # one path with build/install interfaces so the target can be exported.
  get_target_property(_coroio_includes coroio INTERFACE_INCLUDE_DIRECTORIES)
  get_filename_component(_coroio_source_include "${PROJECT_SOURCE_DIR}/coroio" ABSOLUTE)
  list(REMOVE_ITEM _coroio_includes
    "${PROJECT_SOURCE_DIR}/coroio/coroio/.."
    "${_coroio_source_include}")
  list(APPEND _coroio_includes
    "$<BUILD_INTERFACE:${_coroio_source_include}>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>")
  set_property(TARGET coroio PROPERTY INTERFACE_INCLUDE_DIRECTORIES "${_coroio_includes}")
  set_target_properties(coroio PROPERTIES EXPORT_NAME coroio)
  install(TARGETS coroio EXPORT miniraftTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(DIRECTORY "${PROJECT_SOURCE_DIR}/coroio/coroio/"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/coroio
    FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
  add_subdirectory(miniraft/net)
  add_subdirectory(examples)
endif()
if(BUILD_TESTING)
  add_subdirectory(test)
endif()
if(MINIRAFT_BUILD_FUZZERS)
  add_subdirectory(fuzz)
endif()

set(MINIRAFT_INSTALL_CMAKEDIR "${CMAKE_INSTALL_LIBDIR}/cmake/miniraft")
configure_package_config_file(
  cmake/miniraftConfig.cmake.in
  "${CMAKE_CURRENT_BINARY_DIR}/miniraftConfig.cmake"
  INSTALL_DESTINATION "${MINIRAFT_INSTALL_CMAKEDIR}"
)
write_basic_package_version_file(
  "${CMAKE_CURRENT_BINARY_DIR}/miniraftConfigVersion.cmake"
  VERSION "${PROJECT_VERSION}"
  COMPATIBILITY SameMajorVersion
)
install(FILES
  "${CMAKE_CURRENT_BINARY_DIR}/miniraftConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/miniraftConfigVersion.cmake"
  DESTINATION "${MINIRAFT_INSTALL_CMAKEDIR}"
)
