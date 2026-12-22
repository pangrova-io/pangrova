# ==============================================================================
# FindLanceCFFI.cmake — Require the pinned Lance Rust C ABI artifact.
#
# There is intentionally one artifact per build:
#   * repository builds consume pangrova-lance/target/<host>/release; or
#   * packaged builds set LANCE_FFI_PREFIX to an install tree with lib/include.
#
# Debug archives, Cargo's unqualified target/release directory, and ambient
# system libraries are rejected so a Worker cannot silently link a different
# Lance implementation than the one its headers describe.
# ==============================================================================

set(_LANCE_FFI_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../pangrova-lance")

if(APPLE AND (CMAKE_SYSTEM_PROCESSOR STREQUAL "aarch64" OR
              CMAKE_SYSTEM_PROCESSOR STREQUAL "arm64"))
  set(_LANCE_TARGET "aarch64-apple-darwin")
elseif(APPLE AND CMAKE_SYSTEM_PROCESSOR STREQUAL "x86_64")
  set(_LANCE_TARGET "x86_64-apple-darwin")
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
       CMAKE_SYSTEM_PROCESSOR STREQUAL "x86_64")
  set(_LANCE_TARGET "x86_64-unknown-linux-gnu")
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
       (CMAKE_SYSTEM_PROCESSOR STREQUAL "aarch64" OR
        CMAKE_SYSTEM_PROCESSOR STREQUAL "arm64"))
  set(_LANCE_TARGET "aarch64-unknown-linux-gnu")
else()
  message(FATAL_ERROR
    "Lance C FFI has no pinned artifact for ${CMAKE_SYSTEM_NAME}/${CMAKE_SYSTEM_PROCESSOR}")
endif()

if(LANCE_FFI_PREFIX)
  set(_LANCE_C_FFI_LIB_PATH
    "${LANCE_FFI_PREFIX}/lib/liblance_c_ffi.a")
  set(_LANCE_C_FFI_INCLUDE_PATH "${LANCE_FFI_PREFIX}/include")
  set(_LANCE_FS_INCLUDE_PATH "${_LANCE_C_FFI_INCLUDE_PATH}")
else()
  set(_LANCE_C_FFI_LIB_PATH
    "${_LANCE_FFI_SOURCE_DIR}/target/${_LANCE_TARGET}/release/liblance_c_ffi.a")
  set(_LANCE_C_FFI_INCLUDE_PATH "${_LANCE_FFI_SOURCE_DIR}/include")
  set(_LANCE_FS_INCLUDE_PATH
    "${CMAKE_CURRENT_SOURCE_DIR}/../pangrova-filesystem/pangrova-filesystem-native/include")
endif()

if(NOT EXISTS "${_LANCE_C_FFI_LIB_PATH}")
  message(FATAL_ERROR
    "Required pinned Lance C FFI Release archive is missing: ${_LANCE_C_FFI_LIB_PATH}. "
    "Run pangrova-lance/bin/build-lance-ffi.sh before configuring CMake.")
endif()
if(NOT EXISTS "${_LANCE_C_FFI_INCLUDE_PATH}/lance_c_ffi.h")
  message(FATAL_ERROR
    "Required Lance C FFI header is missing: ${_LANCE_C_FFI_INCLUDE_PATH}/lance_c_ffi.h")
endif()

if(NOT EXISTS "${_LANCE_FS_INCLUDE_PATH}/pangrova_fs_ffi.h")
  message(FATAL_ERROR "Required Native filesystem C FFI header is missing: ${_LANCE_FS_INCLUDE_PATH}/pangrova_fs_ffi.h")
endif()

find_package(Python3 3.10 COMPONENTS Interpreter REQUIRED)
set(_LANCE_PROVENANCE_COMMAND
  "${Python3_EXECUTABLE}" "${_LANCE_FFI_SOURCE_DIR}/bin/lance-ffi-provenance.py" verify
  --root "${CMAKE_CURRENT_SOURCE_DIR}/.."
  --archive "${_LANCE_C_FFI_LIB_PATH}"
  --header "${_LANCE_C_FFI_INCLUDE_PATH}/lance_c_ffi.h"
  --target "${_LANCE_TARGET}")
execute_process(COMMAND ${_LANCE_PROVENANCE_COMMAND}
  RESULT_VARIABLE _LANCE_PROVENANCE_RESULT ERROR_VARIABLE _LANCE_PROVENANCE_ERROR)
if(NOT _LANCE_PROVENANCE_RESULT EQUAL 0)
  message(FATAL_ERROR "${_LANCE_PROVENANCE_ERROR}")
endif()
# Recheck at build time as protocol/Rust inputs can change after configuration.
add_custom_target(lance_c_ffi_provenance
  COMMAND ${_LANCE_PROVENANCE_COMMAND}
  COMMENT "Verify Lance Rust archive, header and canonical protocol provenance"
  VERBATIM)
add_library(lance_c_ffi STATIC IMPORTED)
add_dependencies(lance_c_ffi lance_c_ffi_provenance)
set_target_properties(lance_c_ffi PROPERTIES
  IMPORTED_LOCATION "${_LANCE_C_FFI_LIB_PATH}"
  INTERFACE_INCLUDE_DIRECTORIES "${_LANCE_C_FFI_INCLUDE_PATH};${_LANCE_FS_INCLUDE_PATH}"
)

# Rust static libraries require these platform libraries at the final link.
if(APPLE)
  set_property(TARGET lance_c_ffi APPEND PROPERTY
    INTERFACE_LINK_LIBRARIES
    "-framework Security" "-framework CoreFoundation" "-lSystem" "-lm")
else()
  set_property(TARGET lance_c_ffi APPEND PROPERTY
    INTERFACE_LINK_LIBRARIES "-ldl" "-lrt" "-lpthread" "-lm")
endif()

set(LANCE_C_FFI_LIB "${_LANCE_C_FFI_LIB_PATH}" CACHE FILEPATH
  "Pinned Lance C FFI static library" FORCE)
set(LANCE_C_FFI_INCLUDE "${_LANCE_C_FFI_INCLUDE_PATH}" CACHE PATH
  "Pinned Lance C FFI include directory" FORCE)

message(STATUS "Lance C FFI required artifact: ${LANCE_C_FFI_LIB}")
