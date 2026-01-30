cmake_minimum_required(VERSION 3.20)
project(eventbus VERSION 0.1.0 LANGUAGES CXX)

option(EVENTBUS_BUILD_TESTS "Build tests" ON)
option(EVENTBUS_BUILD_BENCH "Build benchmarks" ON)
option(EVENTBUS_BUILD_EXAMPLES "Build examples" ON)
option(EVENTBUS_SANITIZE "Enable sanitizers" OFF)

find_package(Threads REQUIRED)

add_library(eventbus INTERFACE)
target_include_directories(eventbus INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

target_compile_features(eventbus INTERFACE cxx_std_23)

if (EVENTBUS_SANITIZE AND (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU"))
  target_compile_options(eventbus INTERFACE -fsanitize=address,undefined)
  target_link_options(eventbus INTERFACE -fsanitize=address,undefined)
endif()

if (EVENTBUS_BUILD_TESTS)
  add_executable(eventbus_tests
    tests/test_main.cpp
    tests/test_registry.cpp
    tests/test_ring_buffer.cpp
    tests/test_event_bus.cpp
    tests/alloc_counter.cpp
  )
  target_link_libraries(eventbus_tests PRIVATE eventbus Threads::Threads)
endif()

if (EVENTBUS_BUILD_BENCH)
  add_executable(eventbus_bench bench/bench_main.cpp)
  target_link_libraries(eventbus_bench PRIVATE eventbus Threads::Threads)
endif()

if (EVENTBUS_BUILD_EXAMPLES)
  add_executable(eventbus_example examples/basic.cpp)
  target_link_libraries(eventbus_example PRIVATE eventbus Threads::Threads)
  add_executable(eventbus_blocking_example examples/blocking.cpp)
  target_link_libraries(eventbus_blocking_example PRIVATE eventbus Threads::Threads)
endif()

include(GNUInstallDirs)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(TARGETS eventbus EXPORT eventbusTargets)
install(EXPORT eventbusTargets
  FILE eventbusTargets.cmake
  NAMESPACE eventbus::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/eventbus
)

include(CMakePackageConfigHelpers)
write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/eventbusConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion
)
configure_package_config_file(
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake/eventbusConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/eventbusConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/eventbus
)
install(FILES
  ${CMAKE_CURRENT_BINARY_DIR}/eventbusConfig.cmake
  ${CMAKE_CURRENT_BINARY_DIR}/eventbusConfigVersion.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/eventbus
)
