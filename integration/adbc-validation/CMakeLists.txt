cmake_minimum_required(VERSION 3.20)
project(adbc_bigquery_validation LANGUAGES C CXX)

set(CMAKE_C_STANDARD 99)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(BIGQUERY_VALIDATION_SANITIZE ""
    CACHE STRING "comma-separated sanitizers for the C++ validation process")
if(BIGQUERY_VALIDATION_SANITIZE)
  add_compile_options(-fsanitize=${BIGQUERY_VALIDATION_SANITIZE}
                      -fno-omit-frame-pointer -fno-sanitize-recover=all)
  add_link_options(-fsanitize=${BIGQUERY_VALIDATION_SANITIZE})
endif()

set(BIGQUERY_CARGO_MANIFEST "${CMAKE_CURRENT_SOURCE_DIR}/../../Cargo.toml")
set(BIGQUERY_CARGO_LOCK "${CMAKE_CURRENT_SOURCE_DIR}/../../Cargo.lock")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             "${BIGQUERY_CARGO_MANIFEST}" "${BIGQUERY_CARGO_LOCK}")
file(READ "${BIGQUERY_CARGO_LOCK}" BIGQUERY_CARGO_LOCK_CONTENTS)

# Derive the Arrow ADBC release from the locked Rust crates so the harness
# validates the release the driver builds against; a restated tag drifts.
# Release N publishes the Rust crates as 0.N.0 and is tagged apache-arrow-adbc-N.
# Reconfigure when the lock changes, and FORCE the cache value so a version bump
# overrides a stale CMakeCache.txt.
string(REGEX MATCHALL
       "\nname = \"adbc_(core|driver_manager|ffi)\"\nversion = \"[^\"]+\""
       BIGQUERY_ADBC_PINS "${BIGQUERY_CARGO_LOCK_CONTENTS}")
set(BIGQUERY_ADBC_RELEASES "")
foreach(pin IN LISTS BIGQUERY_ADBC_PINS)
  if(NOT pin MATCHES "version = \"0\\.([0-9]+)\\.0\"$")
    message(FATAL_ERROR "${BIGQUERY_CARGO_LOCK} locks an ADBC crate at a "
                        "version that maps to no release tag:${pin}")
  endif()
  list(APPEND BIGQUERY_ADBC_RELEASES "${CMAKE_MATCH_1}")
endforeach()
list(LENGTH BIGQUERY_ADBC_PINS BIGQUERY_ADBC_PIN_COUNT)
list(REMOVE_DUPLICATES BIGQUERY_ADBC_RELEASES)
list(LENGTH BIGQUERY_ADBC_RELEASES BIGQUERY_ADBC_RELEASE_COUNT)
if(NOT BIGQUERY_ADBC_PIN_COUNT EQUAL 3 OR NOT BIGQUERY_ADBC_RELEASE_COUNT EQUAL 1)
  message(FATAL_ERROR
          "${BIGQUERY_CARGO_LOCK} must lock adbc_core, adbc_driver_manager and "
          "adbc_ffi once each at one ADBC release; found:${BIGQUERY_ADBC_PINS}")
endif()
set(ARROW_ADBC_TAG "apache-arrow-adbc-${BIGQUERY_ADBC_RELEASES}"
    CACHE STRING "apache/arrow-adbc release tag derived from Cargo.lock" FORCE)
message(STATUS "Arrow ADBC release from Cargo.lock: ${ARROW_ADBC_TAG}")

# GetInfo reports the package version and the pinned BigQuery client library;
# derive the adapter's expectations from the same sources.
file(STRINGS "${BIGQUERY_CARGO_MANIFEST}" BIGQUERY_DRIVER_VERSION
     REGEX "^version = \"[^\"]+\"$" LIMIT_COUNT 1)
string(REGEX REPLACE "^version = \"([^\"]+)\"$" "\\1" BIGQUERY_DRIVER_VERSION
       "${BIGQUERY_DRIVER_VERSION}")
string(REGEX MATCHALL "\nname = \"google-cloud-bigquery\"\nversion = \"[^\"]+\""
       BIGQUERY_CLIENT_PINS "${BIGQUERY_CARGO_LOCK_CONTENTS}")
list(LENGTH BIGQUERY_CLIENT_PINS BIGQUERY_CLIENT_PIN_COUNT)
if(NOT BIGQUERY_DRIVER_VERSION OR NOT BIGQUERY_CLIENT_PIN_COUNT EQUAL 1)
  message(FATAL_ERROR "cannot derive the driver version from "
                      "${BIGQUERY_CARGO_MANIFEST} and one google-cloud-bigquery "
                      "version from ${BIGQUERY_CARGO_LOCK}")
endif()
string(REGEX REPLACE ".*version = \"([^\"]+)\"" "\\1" BIGQUERY_CLIENT_VERSION
       "${BIGQUERY_CLIENT_PINS}")

include(FetchContent)
find_package(Git REQUIRED)

# CMake reruns the patch step only when its command line changes, so the
# command carries the patch's hash.
set(BIGQUERY_VALIDATION_PATCH
    "${CMAKE_CURRENT_SOURCE_DIR}/patches/validation-quirks.patch")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             "${BIGQUERY_VALIDATION_PATCH}")
file(SHA256 "${BIGQUERY_VALIDATION_PATCH}" BIGQUERY_VALIDATION_PATCH_SHA256)

set(ADBC_DRIVER_MANAGER ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_TESTS ON CACHE BOOL "" FORCE)
set(ADBC_WITH_VENDORED_FMT ON CACHE BOOL "" FORCE)
set(ADBC_WITH_VENDORED_NANOARROW ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_SHARED ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_STATIC OFF CACHE BOOL "" FORCE)
set(ADBC_DRIVER_FLIGHTSQL OFF CACHE BOOL "" FORCE)
set(ADBC_DRIVER_POSTGRESQL OFF CACHE BOOL "" FORCE)
set(ADBC_DRIVER_SQLITE OFF CACHE BOOL "" FORCE)
set(ADBC_INTEGRATION_DUCKDB OFF CACHE BOOL "" FORCE)

# Use the GoogleTest that Arrow ADBC pins, never an installed one.
set(CMAKE_DISABLE_FIND_PACKAGE_GTest TRUE)

FetchContent_Declare(
  arrow_adbc
  GIT_REPOSITORY https://github.com/apache/arrow-adbc.git
  GIT_TAG ${ARROW_ADBC_TAG}
  SOURCE_SUBDIR c
  PATCH_COMMAND
    "${CMAKE_COMMAND}" "-DGIT_EXECUTABLE=${GIT_EXECUTABLE}"
    "-DSOURCE_DIR=<SOURCE_DIR>"
    "-DPATCH_FILE=${BIGQUERY_VALIDATION_PATCH}"
    "-DPATCH_SHA256=${BIGQUERY_VALIDATION_PATCH_SHA256}"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/apply-patch.cmake")
FetchContent_MakeAvailable(arrow_adbc)

add_executable(bigquery_validation bigquery_validation.cc)
target_compile_definitions(
  bigquery_validation
  PRIVATE "BIGQUERY_DRIVER_VERSION=\"${BIGQUERY_DRIVER_VERSION}\""
          "BIGQUERY_VENDOR_VERSION=\"google-cloud-bigquery ${BIGQUERY_CLIENT_VERSION}\"")
target_link_libraries(bigquery_validation PRIVATE adbc_validation
                                                   adbc_driver_manager_shared
                                                   GTest::gtest)
target_include_directories(
  bigquery_validation SYSTEM
  PRIVATE "${arrow_adbc_SOURCE_DIR}/c" "${arrow_adbc_SOURCE_DIR}/c/include"
          "${arrow_adbc_SOURCE_DIR}/c/vendor" "${arrow_adbc_SOURCE_DIR}/c/driver")

target_compile_options(
  bigquery_validation PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion
                              -Wsign-conversion -Werror)

# Compiled with the suite so the example tracks the pinned driver manager.
add_executable(query_example ../../examples/query.c)
target_link_libraries(query_example PRIVATE adbc_driver_manager_shared)
target_include_directories(query_example SYSTEM
                           PRIVATE "${arrow_adbc_SOURCE_DIR}/c/include")
target_compile_options(query_example PRIVATE -Wall -Wextra -Wpedantic -Werror)
