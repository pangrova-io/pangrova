# Independent exact SDK component qualification, not a production Worker target.
# EXCLUDE_FROM_ALL ensures ordinary dev and sanitizer builds do not fetch the SDK.
# Hosted Linux explicitly builds this target and fails on any fixture failure.
include(ExternalProject)
find_package(CURL REQUIRED)
find_package(Threads REQUIRED)
if(NOT TARGET pangrova_proto OR NOT TARGET OpenSSL::SSL OR NOT TARGET OpenSSL::Crypto)
  message(FATAL_ERROR "OSS qualification requires the canonical Native protobuf and OpenSSL targets")
endif()

set(_oss_tools "${CMAKE_CURRENT_SOURCE_DIR}/test-tools/oss-range-qualification")
file(STRINGS "${_oss_tools}/sdk-source.lock" _oss_pin)
list(LENGTH _oss_pin _oss_pin_count)
if(NOT _oss_pin_count EQUAL 2)
  message(FATAL_ERROR "Invalid official OSS SDK source pin")
endif()
list(GET _oss_pin 0 _oss_tag)
list(GET _oss_pin 1 _oss_ref)
string(LENGTH "${_oss_ref}" _oss_ref_length)
if(NOT _oss_tag MATCHES "^[0-9]+[.][0-9]+[.][0-9]+$"
    OR NOT _oss_ref MATCHES "^[0-9a-f]+$" OR NOT _oss_ref_length EQUAL 40)
  message(FATAL_ERROR "Invalid official OSS SDK source pin")
endif()

set(_oss_work "${CMAKE_CURRENT_BINARY_DIR}/oss-range-qualification")
set(_oss_source "${_oss_work}/source-${_oss_ref}")
set(_oss_build "${_oss_work}/sdk-build-${_oss_ref}")
set(_oss_archive "${_oss_build}/lib/libalibabacloud-oss-cpp-sdk.a")
set(_oss_fixture "${CMAKE_CURRENT_SOURCE_DIR}/src/engine/resource")
set(_oss_map "${_oss_work}/probe-link.map")
file(MAKE_DIRECTORY "${_oss_source}/sdk/include")

# Same selected compiler and concrete curl/SSL dependencies as the Native
# development build. No private system protobuf or second SDK transport.
get_target_property(_oss_curl_headers CURL::libcurl INTERFACE_INCLUDE_DIRECTORIES)
if(NOT _oss_curl_headers OR NOT OPENSSL_INCLUDE_DIR)
  message(FATAL_ERROR "OSS qualification requires concrete Native curl and OpenSSL headers")
endif()
list(GET _oss_curl_headers 0 _oss_curl_include)
ExternalProject_Add(pangrova_oss_sdk_qualification
  PREFIX "${_oss_work}/external-${_oss_ref}"
  SOURCE_DIR "${_oss_source}"
  BINARY_DIR "${_oss_build}"
  DOWNLOAD_COMMAND bash "${_oss_tools}/prepare-sdk.sh" "${_oss_work}"
  UPDATE_COMMAND ""
  PATCH_COMMAND ""
  CMAKE_ARGS
    "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}"
    "-DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}"
    "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}"
    "-DCMAKE_POSITION_INDEPENDENT_CODE=ON"
    "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON"
    "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}"
    "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS} -Wno-error=deprecated-declarations"
    "-DCMAKE_C_FLAGS_RELEASE=${CMAKE_C_FLAGS_RELEASE}"
    "-DCMAKE_CXX_FLAGS_RELEASE=${CMAKE_CXX_FLAGS_RELEASE}"
    "-DCURL_INCLUDE_DIR=${_oss_curl_include}"
    "-DCURL_LIBRARY_RELEASE=$<TARGET_FILE:CURL::libcurl>"
    "-DOPENSSL_INCLUDE_DIR=${OPENSSL_INCLUDE_DIR}"
    "-DOPENSSL_SSL_LIBRARY=$<TARGET_FILE:OpenSSL::SSL>"
    "-DOPENSSL_CRYPTO_LIBRARY=$<TARGET_FILE:OpenSSL::Crypto>"
    "-DBUILD_SHARED_LIBS=OFF"
    "-DBUILD_SAMPLE=OFF"
    "-DBUILD_TESTS=OFF"
  BUILD_COMMAND "${CMAKE_COMMAND}" --build <BINARY_DIR> --target cpp-sdk --parallel 2
  INSTALL_COMMAND ""
  BUILD_BYPRODUCTS "${_oss_archive}"
  EXCLUDE_FROM_ALL TRUE
)
add_library(pangrova_oss_qualified_sdk STATIC IMPORTED)
set_target_properties(pangrova_oss_qualified_sdk PROPERTIES IMPORTED_LOCATION "${_oss_archive}")
add_dependencies(pangrova_oss_qualified_sdk pangrova_oss_sdk_qualification)

add_executable(pangrova_oss_range_probe EXCLUDE_FROM_ALL
  "${_oss_tools}/stable_range.cc"
  "${_oss_fixture}/oss/OssScopedVersionReader.cc"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/engine/split/ExactSourceIdentity.cpp"
  "${_oss_fixture}/TaskObjectReadBudget.cpp"
  "${_oss_fixture}/ScopedVersionReadLease.cpp"
  "${_oss_fixture}/WorkerStorageAuthority.cpp"
)
target_include_directories(pangrova_oss_range_probe PRIVATE
  "${CMAKE_CURRENT_SOURCE_DIR}/src" "${_oss_source}/sdk/include")
target_compile_options(pangrova_oss_range_probe PRIVATE -Wall -Wextra -Werror)
target_link_libraries(pangrova_oss_range_probe PRIVATE pangrova_oss_qualified_sdk pangrova_proto
  CURL::libcurl OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
target_link_options(pangrova_oss_range_probe PRIVATE "-Wl,-Map,${_oss_map}")

foreach(_oss_lease_test lease_open lease_call_start)
  add_executable(pangrova_oss_${_oss_lease_test} EXCLUDE_FROM_ALL
    "${_oss_tools}/${_oss_lease_test}.cc" "${_oss_fixture}/TaskObjectReadBudget.cpp")
  target_include_directories(pangrova_oss_${_oss_lease_test} PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
  target_compile_options(pangrova_oss_${_oss_lease_test} PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(pangrova_oss_${_oss_lease_test} PRIVATE Threads::Threads)
endforeach()

add_custom_target(pangrova_oss_range_qualification
  COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_oss_work}/artifact"
  COMMAND "$<TARGET_FILE:pangrova_oss_lease_open>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/stable_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" lifecycle
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" task-cancel
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" cname-lifecycle
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" cname-task-cancel
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/bench_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "$<TARGET_FILE:pangrova_oss_lease_call_start>"
  COMMAND bash "${_oss_tools}/record-qualification.sh" "${_oss_work}" "${_oss_archive}"
    "$<TARGET_FILE:pangrova_oss_range_probe>" "${_oss_map}" "${CMAKE_CXX_COMPILER}"
    "${CMAKE_BUILD_TYPE}" "${PROTOC_EXECUTABLE}" "$<TARGET_FILE:CURL::libcurl>"
    "$<TARGET_FILE:OpenSSL::SSL>" "$<TARGET_FILE:OpenSSL::Crypto>"
    "${_oss_curl_include}" "${OPENSSL_INCLUDE_DIR}"
  DEPENDS pangrova_oss_range_probe pangrova_oss_lease_open pangrova_oss_lease_call_start
  USES_TERMINAL VERBATIM
)
