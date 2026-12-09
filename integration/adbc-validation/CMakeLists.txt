cmake_minimum_required(VERSION 3.24)
project(adbc_bigquery_validation LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(cargo_manifest "${CMAKE_CURRENT_SOURCE_DIR}/../../Cargo.toml")
set(cargo_lock "${CMAKE_CURRENT_SOURCE_DIR}/../../Cargo.lock")
set(validation_patch "${CMAKE_CURRENT_SOURCE_DIR}/validation-quirks.patch")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
             "${cargo_manifest}" "${cargo_lock}" "${validation_patch}")

function(read_version variable file regex)
  file(READ "${file}" text)
  if(NOT text MATCHES "${regex}")
    message(FATAL_ERROR "${file} has no match for ${regex}")
  endif()
  set(${variable} "${CMAKE_MATCH_1}" PARENT_SCOPE)
endfunction()
# Test with the Arrow ADBC release whose Rust crates the driver uses: release N has them at 0.N.0.
read_version(adbc_release "${cargo_lock}"
             "name = \"adbc_core\"\nversion = \"0\\.([0-9]+)\\.0\"")
# GetInfo reports these two.
read_version(driver_version "${cargo_manifest}" "\nversion = \"([^\"]+)\"")
read_version(client_version "${cargo_lock}"
             "name = \"google-cloud-bigquery\"\nversion = \"([^\"]+)\"")

set(ADBC_DRIVER_MANAGER ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_TESTS ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_SHARED ON CACHE BOOL "" FORCE)
set(ADBC_BUILD_STATIC OFF CACHE BOOL "" FORCE)
set(ADBC_WITH_VENDORED_FMT ON CACHE BOOL "" FORCE)
set(ADBC_WITH_VENDORED_NANOARROW ON CACHE BOOL "" FORCE)
# Use the GoogleTest that Arrow ADBC pins, never an installed one.
set(CMAKE_DISABLE_FIND_PACKAGE_GTest TRUE)

include(FetchContent)
# A changed patch must start from fresh sources, which a changed download name extracts.
file(SHA256 "${validation_patch}" patch_hash)
FetchContent_Declare(
  arrow_adbc
  URL "https://github.com/apache/arrow-adbc/archive/refs/tags/apache-arrow-adbc-${adbc_release}.tar.gz"
  DOWNLOAD_NAME "arrow-adbc-${patch_hash}.tar.gz"
  SOURCE_SUBDIR c
  PATCH_COMMAND patch -p1 -i "${validation_patch}")
FetchContent_MakeAvailable(arrow_adbc)

add_executable(bigquery_validation bigquery_validation.cc)
target_compile_definitions(
  bigquery_validation
  PRIVATE "BIGQUERY_DRIVER_VERSION=\"${driver_version}\""
          "BIGQUERY_VENDOR_VERSION=\"google-cloud-bigquery ${client_version}\"")
target_link_libraries(bigquery_validation PRIVATE adbc_validation
                                                  adbc_driver_manager_shared
                                                  GTest::gtest GTest::gmock)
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
