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

#### Windows (PowerShell + MSVC / Visual Studio Build Tools)
```powershell
# Build Release (with Windows ETW TraceLogging enabled)
.\scripts\windows\build.ps1 -Configuration Release

# Or build Debug
.\scripts\windows\build.ps1 -Configuration Debug

# Or using CMake directly:
cmake -B build -S . -DRAFT_ENABLE_ETW=ON
cmake --build build --config Release
```

#### Linux (GCC / Clang)
```bash
cmake -B build -S . -DCMAKE_BUILD_TYPE=Release
cmake --build build
./build/raft_test
./build/raft_benchmark
```

### Run Google Test Suite
Verify cluster correctness and chaos safety invariants (10 test cases):
```powershell
.\build\Release\raft_test.exe
```

### Run Performance Benchmark & Workloads
Run default benchmark or targeted reproducible workloads:
```powershell
.\build\Release\raft_benchmark.exe
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10
```

---

### Windows Performance Analyzer / ETW

The engine includes lightweight **Windows TraceLogging (ETW)** instrumentation (`RaftConsensusEngine`, GUID `{7A3B9C4E-2D1F-4E8A-9C5B-6D4E2F1A8B30}`, zero-cost no-op on Linux) alongside **Windows Performance Recorder (WPR)** automation scripts in [scripts/windows/](file:///d:/Raft_project/scripts/windows/) and a custom WPR profile in [benchmarks/windows/raft-etw.wprp](file:///d:/Raft_project/benchmarks/windows/raft-etw.wprp).

#### Automated Profiling Workflow (Administrator PowerShell)
```powershell
# Builds Release, starts WPR (GeneralProfile + FileIO + RaftConsensusEngine ETW), runs workloads, and saves ETL
.\scripts\windows\profile-raft.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10
```

#### Manual WPR Workflow (Administrator PowerShell)
```powershell
.\scripts\windows\start-trace.ps1 -Profile Full
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload concurrent -DurationSec 10
.\scripts\windows\stop-trace.ps1 -OutputPath raft-performance.etl
```
Or using raw `wpr.exe` commands:
```powershell
wpr -start GeneralProfile -start FileIO -start .\benchmarks\windows\raft-etw.wprp!RaftConsensus.Verbose -filemode
.\build\Release\raft_benchmark.exe --workload all
wpr -stop raft-performance.etl
```

Open the resulting `.etl` trace in **Windows Performance Analyzer (WPA)** (`wpa raft-performance.etl`) to inspect CPU (Precise & Sampled), Disk I/O, File I/O, Memory Working Set, and `RaftConsensusEngine` events under **System Activity -> Generic Events**. See [docs/windows-performance-profiling.md](file:///d:/Raft_project/docs/windows-performance-profiling.md) for the complete guide.

#### Skills: Windows Performance Analyzer / ETW
- **Build & Profile on Windows**: Build multi-config (`Release` / `Debug`) C++17 Raft targets with MSVC/CMake and automate reproducible multi-node workloads (3-node, 5-node, election, heartbeat, replication, concurrent clients, follower failure/recovery).
- **Capture ETW Traces**: Record system-level and application-level `TraceLogging` ETW traces (`RaftConsensusEngine`) using WPR profiles (`GeneralProfile`, `FileIO`, `Network`, and `raft-etw.wprp`).
- **Analyze System & RPC Activity**: Inspect CPU Usage (Precise and Sampled), Disk I/O, File I/O (`FileIO` profile), Working Set memory, and RPC timing/drops via `RaftConsensusEngine` ETW events (noting that in-process `NetworkRouter` RPCs do not emit kernel `Microsoft-Windows-TCPIP` traffic).
- **Correlate Raft Events with OS Telemetry**: Align `LeaderElection*`, `LogReplication*`, `LogPersistence*`, `Heartbeat*`, `NodeStateTransition`, `ReadIndexCompleted`, and `Rpc*` ETW events against OS thread scheduling and file flush stalls in WPA.
- **Identify Performance Bottlenecks**: Diagnose synchronous WAL rewrite latency (`Persist()`), split-vote election delays, lock/queue contention in `CommandDispatcher`, and circuit-breaker cooldown impacts.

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