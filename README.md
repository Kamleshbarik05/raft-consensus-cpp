# raft-consensus-cpp: Production-Grade Raft Consensus Engine in C++17

[![CI](https://github.com/Kamleshbarik05/raft-consensus-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/Kamleshbarik05/raft-consensus-cpp/actions/workflows/ci.yml)

A highly optimized, multi-threaded implementation of the Raft Distributed Consensus Protocol in modern C++ (C++17). Designed for high performance and strict correctness under adversarial network chaos, this engine replicates a distributed state machine (key-value database) across a 3-node cluster.

---

## Key Architectural Improvements and Performance Highlights

*   Command Pattern Architecture: Decoupled synchronous RPC entry points from state execution using RaftCommand objects and a single-threaded CommandDispatcher pool, ensuring thread safety and preventing deadlocks.
*   Google Test (GTest) Suite: Comprehensive verification covering split-brain partitions, leader crashes mid-write, term clock monotonicity, and linearizability.
*   CI/CD Pipeline: GitHub Actions integration compiling and executing GTest binaries automatically on push/PR.
*   Performance Metrics (from Benchmark Executable):
    *   Write Throughput: ~138.50 write proposals/second.
    *   Optimized ReadIndex Throughput: 7,566.17 reads/second — a 169x speedup over naive log-replication reads (44.77 reads/sec).
    *   Election Convergence Time: ~237.75 ms average recovery/convergence after leader crash.

---

## System Architecture

### 1. Decoupled RPC and State Execution (Command Design Pattern)

To avoid circular header dependencies and serialize RPC requests thread-safely without lock contention, we decoupled incoming RPC calls from node state operations using the Command Pattern:

```
+------------------+         submit()         +-------------------+
|   NetworkRouter  | -----------------------> | CommandDispatcher |
+------------------+                          +---------+---------+
                                                        |
                                                        | worker thread
                                                        v
+------------------+         execute()        +-------------------+
|     RaftNode     | <----------------------- |    RaftCommand    |
+------------------+                          +-------------------+
```

Incoming synchronous network RPCs (HandleRequestVote, HandleAppendEntries) package their arguments and a std::promise into a RaftCommand and submit it to the CommandDispatcher. The dispatcher's single-threaded worker queue serializes execution and resolves the promise back to the synchronous network caller via a std::future.

### 2. ReadIndex Optimization (Linearizable Reads)

Standard Raft requires writing a log entry to the state machine for every read request to avoid stale/dirty reads from a partitioned leader. This limits read performance to disk write speeds. 

ReadIndex optimizes this by avoiding log writes:
1.  On receiving a read request, the leader records its current commitIndex as the readIndex.
2.  The leader broadcasts empty heartbeat AppendEntries to confirm its active leadership with a quorum of peers.
3.  Once the quorum responds, the leader waits until its state machine applies at least up to the readIndex.
4.  The leader reads the value locally from its state machine and returns it to the client.

```
 Client             Leader                     Peers (Quorum)
   |                  |                              |
   |--- read(key) --->|                              |
   |                  |--- Send heartbeats (RPC) --->|
   |                  |<-- Quorum confirmation ------|
   |                  |                              |
   |                  |-- Wait for lastApplied >= readIndex --|
   |<-- return val ---|
```

---

## How to Build and Run Locally

### Prerequisites
*   A C++ compiler supporting C++17 (MSVC 2017+, GCC 7+, or Clang 5+)
*   CMake (v3.15+)

### Step-by-Step Compilation

1.  Configure CMake:
    ```bash
    cmake -B build -S .
    ```

2.  Build All Targets (Engine, Benchmark, and GTest Suite):
    ```bash
    cmake --build build
    ```

### Run Google Test Suite
Verify cluster correctness and chaos safety invariants:
```bash
.\build\Debug\raft_test.exe
```

### Run Performance Benchmark
Run performance benchmarks measuring throughput and convergence:
```bash
.\build\Debug\raft_benchmark.exe
```

---

## Sample Execution Outputs

### 1. Google Test Run
```text
[==========] Running 6 tests from 1 test suite.
[----------] Global test environment set-up.
[----------] 6 tests from RaftTest
[ RUN      ] RaftTest.LeaderElectionSafety
...
[       OK ] RaftTest.LeaderElectionSafety (1188 ms)
[ RUN      ] RaftTest.LogReplicationSuccess
...
[       OK ] RaftTest.LogReplicationSuccess (1664 ms)
[ RUN      ] RaftTest.TermClockMonotonicity
...
[       OK ] RaftTest.TermClockMonotonicity (3157 ms)
[ RUN      ] RaftTest.ReadIndexSafety
...
[       OK ] RaftTest.ReadIndexSafety (4035 ms)
[ RUN      ] RaftTest.ChaosSplitBrainRecovery
...
[       OK ] RaftTest.ChaosSplitBrainRecovery (5724 ms)
[ RUN      ] RaftTest.ChaosLeaderCrashMidWrite
...
[       OK ] RaftTest.ChaosLeaderCrashMidWrite (5764 ms)
[----------] 6 tests from RaftTest (21538 ms total)

[==========] 6 tests from 1 test suite ran. (21539 ms total)
[  PASSED  ] 6 tests.
```

### 2. Benchmark Run
```text
========================================================================
                         RAFT ENGINE BENCHMARK RESULTS
========================================================================
  Metric                          | Value
----------------------------------+-------------------------------------
  Write (Propose) Throughput      | 138.50 ops/sec
  ReadIndex (Optimized) Read Thpt | 7566.17 ops/sec
  Naive Full-Consensus Read Thpt  | 44.77 ops/sec
  ReadIndex Optimization Speedup  | 169.00x
  Leader Election Convergence     | 237.75 ms (avg of 10 trials)
========================================================================
```