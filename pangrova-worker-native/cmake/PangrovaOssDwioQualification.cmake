# Opt-in full linked runtime proof. This does not enable public OSS task dispatch.
# It is a separate target from the lightweight SDK/range component qualification.
add_executable(pangrova_oss_dwio_probe EXCLUDE_FROM_ALL
  "${CMAKE_CURRENT_SOURCE_DIR}/test-tools/oss-range-qualification/dwio_probe.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/engine/compat/ExceptionCheckInstantiations.cpp")
target_include_directories(pangrova_oss_dwio_probe PRIVATE
  "${CMAKE_CURRENT_SOURCE_DIR}/src" "${CMAKE_CURRENT_SOURCE_DIR}/test")
foreach(_pangrova_object_target IN LISTS PANGROVA_OBJECT_TARGETS)
  target_link_libraries(pangrova_oss_dwio_probe PRIVATE "${_pangrova_object_target}")
endforeach()
target_link_libraries(pangrova_oss_dwio_probe PRIVATE pangrova_native_deps)
if(VELOX_FOUND AND VELOX_MONO_LIB)
  if(APPLE)
    target_link_options(pangrova_oss_dwio_probe PRIVATE "-Wl,-force_load,${VELOX_MONO_LIB}")
    target_link_libraries(pangrova_oss_dwio_probe PRIVATE "-lc++abi")
  else()
    target_link_options(pangrova_oss_dwio_probe PRIVATE
      "-Wl,--whole-archive" "${VELOX_MONO_LIB}" "-Wl,--no-whole-archive")
  endif()
endif()
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(pangrova_oss_dwio_probe PRIVATE
    -Wall -Wextra -fstack-protector-strong -Wno-unused-parameter -Wno-deprecated-declarations)
  if(PANGROVA_WERROR)
    target_compile_options(pangrova_oss_dwio_probe PRIVATE -Werror)
  endif()
endif()
add_custom_target(pangrova_oss_dwio_qualification
  COMMAND "${Python3_EXECUTABLE}" -B
    "${CMAKE_CURRENT_SOURCE_DIR}/test-tools/oss-range-qualification/dwio_fixture.py"
    "$<TARGET_FILE:pangrova_oss_dwio_probe>"
  DEPENDS pangrova_oss_dwio_probe
  USES_TERMINAL VERBATIM)
