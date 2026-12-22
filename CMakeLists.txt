cmake_minimum_required(VERSION 3.15)
project(RaftConsensus CXX)

# Require C++17 for modern standard library features (threads, chrono, smart pointers)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(RAFT_ENABLE_ETW "Enable Windows ETW TraceLogging instrumentation" ON)
if(WIN32 AND RAFT_ENABLE_ETW)
    add_compile_definitions(RAFT_ENABLE_ETW=1)
endif()

# Enable strict compiler warnings to maintain high code quality (standard at FAANG)
if(MSVC)
    add_compile_options(/W4 /WX)
else()
    add_compile_options(-Wall -Wextra -Werror)
endif()

# Find the standard threads library for multi-threading
find_package(Threads REQUIRED)

# Include the source folder for header lookups
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/src)

# Define the source files to compile
set(SOURCES
    src/main.cpp
    src/network_router.cpp
    src/raft_node.cpp
    src/raft_etw.cpp
)

# Create the main executable and link it with the thread library
add_executable(raft_engine ${SOURCES})
target_link_libraries(raft_engine PRIVATE Threads::Threads)
if(WIN32)
    target_link_libraries(raft_engine PRIVATE advapi32)
endif()

# Create the benchmark executable and link it with the thread library
set(BENCHMARK_SOURCES
    src/raft_benchmark.cpp
    src/network_router.cpp
    src/raft_node.cpp
    src/raft_etw.cpp
)
add_executable(raft_benchmark ${BENCHMARK_SOURCES})
target_link_libraries(raft_benchmark PRIVATE Threads::Threads)
if(WIN32)
    target_link_libraries(raft_benchmark PRIVATE advapi32 psapi)
endif()


# ==============================================================================
# Google Test integration for unit tests (Enhancement 2)
# ==============================================================================
include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
)
# For Windows MSVC runtime compatibility, avoid overriding compiler/linker options
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()

set(TEST_SOURCES
    src/raft_test.cpp
    src/network_router.cpp
    src/raft_node.cpp
    src/raft_etw.cpp
)

add_executable(raft_test ${TEST_SOURCES})
target_link_libraries(raft_test PRIVATE gtest_main Threads::Threads)
if(WIN32)
    target_link_libraries(raft_test PRIVATE advapi32)
endif()
add_test(NAME raft_tests COMMAND raft_test)