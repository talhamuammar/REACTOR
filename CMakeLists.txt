cmake_minimum_required(VERSION 3.25)
project(REACTOR VERSION 1.0.0 LANGUAGES CXX)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_BINARY_DIR)
    message(FATAL_ERROR "In-source builds are not supported; use: cmake -S . -B build")
endif()
if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "REACTOR requires Linux")
endif()

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(reactor_warnings INTERFACE)
target_compile_options(reactor_warnings INTERFACE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall -Wextra -Wpedantic -Wshadow -Wconversion
    -Wsign-conversion -Wold-style-cast -Wformat=2>)

find_package(Threads REQUIRED)

add_library(reactor_core STATIC
    src/arena.cpp src/executor.cpp src/process.cpp src/process_pool.cpp src/reclaim.cpp src/resources.cpp
    src/task_context.cpp src/telemetry.cpp src/thread_pool.cpp src/workload.cpp)
target_include_directories(reactor_core PUBLIC include)
target_link_libraries(reactor_core PUBLIC Threads::Threads PRIVATE reactor_warnings)

# Launched by the fork+exec model; must sit next to the executables that use it.
add_executable(reactor_worker src/task_worker.cpp)
target_link_libraries(reactor_worker PRIVATE reactor_core reactor_warnings)

add_library(reactor_metrics STATIC benchmarks/metrics.cpp)
target_include_directories(reactor_metrics PUBLIC benchmarks)
target_link_libraries(reactor_metrics PUBLIC reactor_core PRIVATE reactor_warnings)

# Separate process for --memory, so the benchmark stays single-threaded while it forks.
add_executable(reactor_sampler benchmarks/sampler.cpp)
target_link_libraries(reactor_sampler PRIVATE reactor_metrics reactor_warnings)

add_executable(reactor_bench benchmarks/bench.cpp)
target_link_libraries(reactor_bench PRIVATE reactor_metrics reactor_warnings)
add_dependencies(reactor_bench reactor_worker reactor_sampler)

add_executable(reactor_demo tools/reset_demo.cpp)
target_link_libraries(reactor_demo PRIVATE reactor_core reactor_warnings)

add_executable(reactor_reclaim_demo tools/reclaim_demo.cpp)
target_link_libraries(reactor_reclaim_demo PRIVATE reactor_metrics reactor_warnings)

add_executable(reactor_recovery_demo tools/recovery_demo.cpp)
target_link_libraries(reactor_recovery_demo PRIVATE reactor_core reactor_warnings)

add_executable(reactor_probe tools/capability_probe.cpp)
target_link_libraries(reactor_probe PRIVATE reactor_warnings)

include(CTest)
if(BUILD_TESTING)
    add_test(NAME probe.capabilities COMMAND reactor_probe)
    add_test(NAME probe.harness COMMAND reactor_probe --self-test)
    set_tests_properties(probe.capabilities probe.harness PROPERTIES TIMEOUT 120)

    add_executable(reactor_test tests/exec_test.cpp)
    target_link_libraries(reactor_test PRIVATE reactor_metrics reactor_warnings)
    add_dependencies(reactor_test reactor_bench)
    foreach(group workload models limit failures pool recycle ipc adaptive arena reclaim recovery
            reset repeat args latency memory integration)
        add_test(NAME exec.${group} COMMAND reactor_test ${group})
        set_tests_properties(exec.${group} PROPERTIES TIMEOUT 120)
    endforeach()

    # Telemetry and the live dashboard (Python standard library only); skipped without Python.
    find_program(PYTHON3 python3)
    if(PYTHON3)
        add_test(NAME live.dashboard COMMAND ${PYTHON3} ${CMAKE_SOURCE_DIR}/tests/live_demo_test.py)
        set_tests_properties(live.dashboard PROPERTIES TIMEOUT 300
            ENVIRONMENT REACTOR_BUILD=${CMAKE_BINARY_DIR})
    endif()
endif()
