# Independent exact SDK component qualification, not a production Worker target.
# EXCLUDE_FROM_ALL ensures ordinary dev and sanitizer builds do not fetch the SDK.
# Hosted Linux explicitly builds this target and fails on any fixture failure.
include(PangrovaOssSdk)
set(_oss_map "${_oss_work}/probe-link.map")

add_executable(pangrova_oss_range_probe EXCLUDE_FROM_ALL
  "${_oss_tools}/stable_range.cc"
  "${_oss_fixture}/oss/OssScopedVersionReader.cc"
  "${_oss_fixture}/oss/OssSdkMultipartClient.cc"
  "${_oss_fixture}/oss/OssSdkLease.cc"
  "${_oss_fixture}/oss/OssSdkSigner.cc"
  "${_oss_fixture}/ExactObjectRoute.cpp"
  "${_oss_fixture}/FileContentIdentity.cpp"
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

add_executable(pangrova_oss_sdk_lifetime EXCLUDE_FROM_ALL
  "${_oss_tools}/sdk_lifetime.cc" "${_oss_fixture}/oss/OssSdkLease.cc"
  "${_oss_fixture}/oss/OssSdkSigner.cc")
target_include_directories(pangrova_oss_sdk_lifetime PRIVATE
  "${CMAKE_CURRENT_SOURCE_DIR}/src" "${_oss_source}/sdk/include")
target_compile_options(pangrova_oss_sdk_lifetime PRIVATE -Wall -Wextra -Werror)
target_link_libraries(pangrova_oss_sdk_lifetime PRIVATE pangrova_oss_qualified_sdk
  CURL::libcurl OpenSSL::SSL OpenSSL::Crypto Threads::Threads)

foreach(_oss_lease_test lease_open lease_call_start)
  add_executable(pangrova_oss_${_oss_lease_test} EXCLUDE_FROM_ALL
    "${_oss_tools}/${_oss_lease_test}.cc" "${_oss_fixture}/TaskObjectReadBudget.cpp")
  target_include_directories(pangrova_oss_${_oss_lease_test} PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
  target_compile_options(pangrova_oss_${_oss_lease_test} PRIVATE -Wall -Wextra -Werror)
  target_link_libraries(pangrova_oss_${_oss_lease_test} PRIVATE Threads::Threads)
endforeach()

add_executable(pangrova_oss_put_receipt EXCLUDE_FROM_ALL "${_oss_tools}/put_receipt.cc")
target_include_directories(pangrova_oss_put_receipt PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_compile_options(pangrova_oss_put_receipt PRIVATE -Wall -Wextra -Werror -UNDEBUG)

add_custom_target(pangrova_oss_range_qualification
  COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_oss_work}/artifact"
  COMMAND "$<TARGET_FILE:pangrova_oss_lease_open>"
  COMMAND "$<TARGET_FILE:pangrova_oss_sdk_lifetime>"
  COMMAND "$<TARGET_FILE:pangrova_oss_put_receipt>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/stable_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/stable_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" reopen-source
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" lifecycle
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" task-cancel
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" cname-lifecycle
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/lifecycle_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>" cname-task-cancel
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/artifact_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/artifact_write_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "${Python3_EXECUTABLE}" -B "${_oss_tools}/bench_fixture.py" "$<TARGET_FILE:pangrova_oss_range_probe>"
  COMMAND "$<TARGET_FILE:pangrova_oss_lease_call_start>"
  COMMAND bash "${_oss_tools}/record-qualification.sh" "${_oss_work}" "${_oss_archive}"
    "$<TARGET_FILE:pangrova_oss_range_probe>" "${_oss_map}" "${CMAKE_CXX_COMPILER}"
    "${CMAKE_BUILD_TYPE}" "${PROTOC_EXECUTABLE}" "$<TARGET_FILE:CURL::libcurl>"
    "$<TARGET_FILE:OpenSSL::SSL>" "$<TARGET_FILE:OpenSSL::Crypto>"
    "${_oss_curl_include}" "${OPENSSL_INCLUDE_DIR}"
  DEPENDS pangrova_oss_range_probe pangrova_oss_lease_open pangrova_oss_lease_call_start pangrova_oss_sdk_lifetime pangrova_oss_put_receipt
  USES_TERMINAL VERBATIM
)
