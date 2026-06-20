cmake_minimum_required(VERSION 3.15)
project(RaftConsensus CXX)

# Require C++17 for modern standard library features (threads, chrono, smart pointers)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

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
)

# Create the main executable and link it with the thread library
add_executable(raft_engine ${SOURCES})
target_link_libraries(raft_engine PRIVATE Threads::Threads)

# Create the benchmark executable and link it with the thread library
set(BENCHMARK_SOURCES
    src/raft_benchmark.cpp
    src/network_router.cpp
    src/raft_node.cpp
)
add_executable(raft_benchmark ${BENCHMARK_SOURCES})
target_link_libraries(raft_benchmark PRIVATE Threads::Threads)

