# Raft Consensus Engine (`raft-consensus-cpp`)

[![CI](https://github.com/Kamleshbarik05/raft-consensus-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/Kamleshbarik05/raft-consensus-cpp/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C%2B%2B-17-00599C?logo=cplusplus&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-3.15%2B-064F8C?logo=cmake&logoColor=white)
![Google Test](https://img.shields.io/badge/Tests-Google%20Test%201.14.0-4285F4)
![Platforms](https://img.shields.io/badge/Platforms-Windows%20%7C%20Linux-lightgrey)

A multi-threaded Modern C++17 implementation of the **Raft distributed consensus protocol** and a replicated in-memory key-value state machine, built with deterministic and probabilistic fault injection, bounded per-RPC retries, per-peer circuit breakers, ReadIndex linearizable read optimization, Google Test verification, and Windows ETW/WPR performance profiling.

---

## Table of Contents

- [Executive Overview](#executive-overview)
- [Key Features](#key-features)
- [System Architecture](#system-architecture)
- [Raft Consensus Workflow](#raft-consensus-workflow)
- [ReadIndex Optimization](#readindex-optimization)
- [Latest Performance Benchmarks](#latest-performance-benchmarks)
- [Fault Tolerance and Reliability](#fault-tolerance-and-reliability)
- [Testing and Continuous Integration](#testing-and-continuous-integration)
- [Build and Installation Guide](#build-and-installation-guide)
- [Performance Profiling and Observability](#performance-profiling-and-observability)
- [Project Structure](#project-structure)
- [Technical Design Decisions](#technical-design-decisions)
- [Current Limitations and Roadmap](#current-limitations-and-roadmap)
- [Documentation and References](#documentation-and-references)
- [Contribution Guidelines](#contribution-guidelines)

---

## Executive Overview

### The Problem Raft Solves

Distributed storage systems and coordination services require multiple independent nodes to agree on a deterministic sequence of state transitions even when nodes crash, messages are dropped or delayed, or the network partitions. Without consensus, concurrent leaders or divergent logs cause split-brain corruption and lost acknowledgments.

### What This Implementation Provides

`raft-consensus-cpp` implements core Raft consensus mechanics (`RequestVote`, `AppendEntries`, randomized election timeouts, quorum commitment, leader `NOOP` barrier on election, and `ReadIndex` reads) in C++17, paired with an in-process chaos-capable `NetworkRouter` and a `CommandDispatcher`-driven execution model.

### Engineering Challenges Addressed

- **Deadlock-Free RPC Serialization:** Decouples synchronous network call sites from `RaftNode` state mutations using `RaftCommand` objects, `std::promise`/`std::future`, and dedicated dispatcher worker pools (`dispatcher_` and `rpc_pool_`).
- **Read-Path Scalability vs. Linearizability:** Implements `ReadIndex` so healthy leaders serve consistent reads without appending dummy log entries or rewriting persistent state files, while partitioned leaders fail quorum heartbeat checks and reject stale reads.
- **Adversarial Network Resilience:** Combines per-RPC timeouts, bounded retries with exponential backoff and jitter, and per-peer `PeerCircuitBreaker` state machines (`Closed` / `Open` / `HalfOpen`) tested under packet loss, latency spikes, partitions, and node crashes.
- **Low-Overhead Observability:** Instruments Raft lifecycle and RPC spans with Windows TraceLogging (ETW), compiling to zero-cost no-ops on Linux.

### Scope: Educational / Research Engine vs. Production Infrastructure

This repository is an **educational and systems-engineering prototype**, not production-ready distributed infrastructure:

- Nodes run inside a **single OS process** communicating through an in-memory `NetworkRouter` rather than across TCP/gRPC sockets.
- Persistence rewrites a text state file (`node_<id>_state.txt`) using `std::ofstream(..., std::ios::trunc)` without `fsync`/`fdatasync` or `FlushFileBuffers`.
- Snapshotting (`InstallSnapshot`), dynamic cluster membership, Pre-Vote, and client request deduplication are not implemented (see [Current Limitations and Roadmap](#current-limitations-and-roadmap) and [AUDIT.md](AUDIT.md)).

---

## Key Features

### Consensus & State Machine
- **Leader Election & Term Management:** Randomized election timeouts (`150–300 ms`), monotonic `current_term_`, single-vote-per-term (`voted_for_`), and automatic step-down on higher terms.
- **RequestVote & AppendEntries RPCs:** Log up-to-date voting rule (`lastLogTerm` / `lastLogIndex`), `prevLogIndex`/`prevLogTerm` consistency verification, conflict truncation, and `matchIndex` fast-sync hints.
- **Leader Election No-Op Barrier:** Newly elected leaders append a `"NOOP"` entry in `current_term_` (`TransitionToLeader()`), allowing indirect commitment of prior-term replicated entries per Raft Section 5.4.2.
- **Quorum Commitment & Replicated KV Store:** Advances `commit_index_` once a majority of nodes match an index in `current_term_`; `RunApplyLoop()` parses `SET <key> <value>` commands into an in-memory `std::unordered_map` state machine.
- **ReadIndex Optimization:** Serves linearizable leader reads after quorum empty-heartbeat confirmation and `last_applied_ >= readIndex` convergence, bypassing log writes.

### Concurrency, Transport Simulation & Resilience
- **CommandDispatcher Architecture:** Serializes inbound state-mutating RPC handlers (`RequestVoteCommand`, `AppendEntriesCommand`, `HeartbeatCommand`) on a single-threaded dispatcher (`dispatcher_`), while dispatching outbound RPCs concurrently on a 4-worker `rpc_pool_`.
- **Disk State Serialization:** `Persist()` writes `current_term_`, `voted_for_`, and `log_` entries to `node_<id>_state.txt`; `ReadPersist()` reloads them on `RaftNode` construction.
- **Per-RPC Timeouts & Jittered Backoff Retries:** `SendRequestVoteWithRetry()` and `SendAppendEntriesWithRetry()` enforce `RpcConfig::rpc_timeout`, `max_retries`, and half-to-full exponential backoff jitter (`ComputeBackoffWithJitter()`), using interruptible condition-variable waits (`SleepInterruptible()`).
- **Per-Peer Circuit Breakers:** `PeerCircuitBreaker` transitions across `Closed`, `Open`, and `HalfOpen` to stop hammering unreachable peers while allowing single-probe recovery after `breaker_cooldown`.
- **In-Memory Chaos Simulator:** `NetworkRouter` supports deterministic node crashes (`CrashNode` / `RecoverNode`), asymmetric/split-brain partitions (`SetPartition` / `HealPartition`), probabilistic packet loss (`SetPacketLoss`), bounded uniform delays (`SetLatencyRange`), and latency spikes (`SetLatencySpike`).

### Verification, Build & Observability
- **Google Test Suite & Invariant Driver:** 10 GTest cases in [src/raft_test.cpp](src/raft_test.cpp) plus 4 standalone invariant tests in [src/main.cpp](src/main.cpp).
- **CMake Build & GitHub Actions CI:** Cross-platform C++17 build with strict warnings (`/W4 /WX` on MSVC, `-Wall -Wextra -Werror` on GCC/Clang) and automated Ubuntu CI on every push/PR to `main`.
- **Windows ETW TraceLogging & WPR:** Compile-time configurable `RaftConsensusEngine` ETW provider, PowerShell automation under [scripts/windows/](scripts/windows/), custom profile [benchmarks/windows/raft-etw.wprp](benchmarks/windows/raft-etw.wprp), and WPA analysis guide in [docs/windows-performance-profiling.md](docs/windows-performance-profiling.md).

---

## System Architecture

### Component Architecture

```mermaid
flowchart TB
    Client["Client Calls: Propose(cmd) / Read(key)"] --> Node

    subgraph Node["RaftNode (src/raft_node.h / src/raft_node.cpp)"]
        direction TB
        State["Mutex-Protected Raft State\ncurrent_term_, voted_for_, log_, commit_index_, last_applied_"]
        SM["In-Memory KV State Machine\nstate_machine_ (unordered_map)"]
        WAL["State File Persistence\nPersist() / ReadPersist() to node_id_state.txt"]
        Timers["Background Loops\nRunElectionTimer (10 ms) | RunHeartbeatTimer (50 ms) | RunApplyLoop (10 ms)"]

        Inbound["Inbound Handlers\nHandleRequestVoteWithTimeout / HandleAppendEntriesWithTimeout"]
        Disp["CommandDispatcher(1) dispatcher_\nSerializes RequestVote / AppendEntries / Heartbeat Commands"]
        OutPool["CommandDispatcher(4) rpc_pool_\nExecutes OutboundRpcCommand Tasks"]
        Retry["Outbound Resilience\nSendRequestVoteWithRetry / SendAppendEntriesWithRetry + PeerCircuitBreaker"]

        Inbound -->|"Submit RaftCommand + promise"| Disp
        Disp -->|"ProcessRequestVote / ProcessAppendEntries"| State
        Timers -->|"Propose / StartElection / ReplicateLogs"| State
        State -->|"Apply SET entries"| SM
        State -->|"Write state on term/vote/log change"| WAL
        State -->|"Submit OutboundRpcCommand"| OutPool
        OutPool --> Retry
    end

    Router["NetworkRouter (src/network_router.cpp)\nCrashNode | SetPartition | SetPacketLoss | SetLatencySpike | SimulateTransit"]
    ETW["Windows TraceLogging ETW (src/raft_etw.cpp)\nProvider: RaftConsensusEngine (no-op on Linux)"]

    Retry -->|"SendRequestVote / SendAppendEntries (timeout)"| Router
    Router -->|"Routes to peer node"| Inbound
    Node -.->|"Optional lightweight trace events"| ETW
```

### Component Responsibilities

| Component | Source Files | Responsibility |
| :--- | :--- | :--- |
| **`RaftNode`** | [src/raft_node.h](src/raft_node.h), [src/raft_node.cpp](src/raft_node.cpp) | Implements elections, replication, commit tracking, state-machine application, `Propose()`, `Read()`, `Persist()`, retries, and peer breakers. |
| **`RaftCommand` Hierarchy** | [src/raft_command.h](src/raft_command.h) | Encapsulates incoming RPCs (`RequestVoteCommand`, `AppendEntriesCommand`, `HeartbeatCommand`) with `std::promise` replies, plus `OutboundRpcCommand` closures. |
| **`CommandDispatcher`** | [src/command_dispatcher.h](src/command_dispatcher.h) | Thread-safe FIFO task queue + worker thread pool (`mutex_`, `condition_variable`, `workers_`). Used as a 1-thread inbound serializer (`dispatcher_`) and a 4-thread outbound RPC pool (`rpc_pool_`). |
| **`NetworkRouter`** | [src/network_router.h](src/network_router.h), [src/network_router.cpp](src/network_router.cpp) | In-process message bus mapping `nodeId -> RaftNode*`, injecting crashes, network partitions, packet drops, delays, latency spikes, and timeout accounting. |
| **`PeerCircuitBreaker`** | [src/circuit_breaker.h](src/circuit_breaker.h) | Per-peer failure detector (`Closed -> Open -> HalfOpen`) preventing repeated hammering of failed/partitioned peers until `cooldown` expires. |
| **ETW Instrumentation** | [src/raft_etw.h](src/raft_etw.h), [src/raft_etw.cpp](src/raft_etw.cpp) | Refcounted Windows `TraceLoggingProvider` emitting filtered telemetry guarded by `EtwIsEnabled()`. |

### Concurrency Model and Thread Synchronization

Each `RaftNode` owns **8 background threads** once `Start()` completes (plus caller threads invoking `Propose()`, `Read()`, or inspection getters):

1. **`election_thread_` (`RunElectionTimer`)**: Polls every `10 ms`; when `state_ != Leader` and elapsed time since `last_heartbeat_time_` exceeds `election_timeout_` (`150–300 ms`), triggers `StartElection()`.
2. **`heartbeat_thread_` (`RunHeartbeatTimer`)**: Polls every `50 ms`; if `state_ == Leader`, broadcasts `AppendEntries` via `ReplicateLogs()`.
3. **`apply_thread_` (`RunApplyLoop`)**: Polls every `10 ms`; applies entries from `last_applied_ + 1` to `commit_index_` into `state_machine_`.
4. **`dispatcher_` (`CommandDispatcher(1)`)**: Single worker thread serializing all inbound `ProcessRequestVote()` and `ProcessAppendEntries()` executions.
5. **`rpc_pool_` (`CommandDispatcher(4)`)**: Four worker threads executing `OutboundRpcCommand` tasks for elections, replication heartbeats, and `ReadIndex` quorum probes (outbound RPCs are no longer detached OS threads as noted in the earlier `065e0c5` audit).

#### Locking & Shutdown Behavior

- **`RaftNode::mutex_`**: Protects core Raft state (`running_`, `current_term_`, `voted_for_`, `log_`, `commit_index_`, `last_applied_`, `next_index_`, `match_index_`, `state_machine_`, `state_`, timers, and `Persist()`). `RaftNode::mutex_` is never held across network sends (`router_->Send*()`).
- **`RaftNode::config_mutex_` & `stop_mutex_`**: Protect runtime `RpcConfig` updates and interruptible backoff sleeps (`stop_cv_`).
- **`NetworkRouter::mutex_` & `PeerCircuitBreaker::mutex_`**: Protect routing/chaos state and per-peer breaker transitions; `NetworkRouter` drops its mutex before `SimulateTransit()` sleeps and before calling `target->Handle*WithTimeout()`.
- **Clean Shutdown (`RaftNode::Stop()` and `~RaftNode()`)**: `Stop()` sets `running_ = false`, wakes `stop_cv_`, joins `election_thread_`, `heartbeat_thread_`, and `apply_thread_`, and drains `rpc_pool_->Stop()`. `~RaftNode()` invokes `Stop()` and then `dispatcher_->Stop()`.

> **Concurrency Caveat:** `Propose()`, timer loops, and `rpc_pool_` reply callbacks acquire `RaftNode::mutex_` directly rather than passing through `dispatcher_`, and `NetworkRouter` releases `mutex_` before forwarding to `target->Handle*WithTimeout()`, so an in-flight RPC dispatched immediately before `Stop()`/`CrashNode()` may enqueue on `dispatcher_` before noticing `running_ == false`.

---

## Raft Consensus Workflow

### Leader Election & Replicated Write Sequence

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant N1 as Node 1 (Follower -> Candidate -> Leader)
    participant N2 as Node 2 (Follower)
    participant N3 as Node 3 (Follower)

    Note over N1,N3: Cluster Startup - All nodes start as Followers (Term 0)

    N1->>N1: Election timeout (150-300 ms) expires
    N1->>N1: TransitionToCandidate(): Term=1, voted_for_=1, Persist()
    par RequestVote via rpc_pool_
        N1->>N2: RequestVote(term=1, candidateId=1, lastLogIdx, lastLogTerm)
        N1->>N3: RequestVote(term=1, candidateId=1, lastLogIdx, lastLogTerm)
    end
    N2-->>N1: RequestVoteReply(term=1, voteGranted=true)
    N3-->>N1: RequestVoteReply(term=1, voteGranted=true)

    Note over N1: Majority reached (3/3 >= 2)
    N1->>N1: TransitionToLeader(): append Term 1 NOOP, Persist()
    N1->>N2: AppendEntries(term=1, entries=[NOOP])
    N1->>N3: AppendEntries(term=1, entries=[NOOP])
    N2-->>N1: AppendEntriesReply(success=true)
    N3-->>N1: AppendEntriesReply(success=true)
    N1->>N1: Commit Term 1 NOOP (commit_index_=1)

    Client->>N1: Propose("SET x 10")
    N1->>N1: Append {1, "SET x 10"} to log_, Persist()
    par ReplicateLogs via rpc_pool_
        N1->>N2: AppendEntries(term=1, prevLogIdx=1, entries=["SET x 10"], leaderCommit=1)
        N1->>N3: AppendEntries(term=1, prevLogIdx=1, entries=["SET x 10"], leaderCommit=1)
    end
    N2-->>N1: AppendEntriesReply(term=1, success=true, matchIndex=2)
    N3-->>N1: AppendEntriesReply(term=1, success=true, matchIndex=2)
    N1->>N1: Quorum achieved -> commit_index_=2
    N1->>N1: RunApplyLoop() sets state_machine_["x"] = "10"
    N1-->>Client: Propose() returns true
```

### Leader Failure & Election Recovery

1. Followers reset `last_heartbeat_time_` on every valid `AppendEntries` RPC (`leaderCommit` updates commit state asynchronously).
2. If the leader crashes or becomes partitioned, followers stop receiving heartbeats and trigger elections independently after randomized `150–300 ms` intervals.
3. Candidates vote for themselves, increment `current_term_`, persist state, and request votes; only nodes with logs at least as up-to-date as the voter receive votes (`ProcessRequestVote()`).
4. Any node receiving an RPC or reply with `term > current_term_` calls `TransitionToFollower(term)`, preventing split-brain dual leaders in the same term.
5. Note that `Propose()` returns `true` immediately after leader append, `Persist()`, and submitting `OutboundRpcCommand` tasks; replication and state-machine application continue asynchronously unless waited on by a subsequent `Read()` or apply check.

---

## ReadIndex Optimization

### Why Naive Reads Fail

- **Unsafe Local Reads:** Reading directly from `leader->state_machine_` without network verification violates linearizability if a partitioned old leader does not yet realize a new leader was elected in a higher term.
- **Expensive Log-Based Reads:** Appending a log entry for every read forces consensus replication and disk persistence on every query (`NaiveFullConsensusRead` in [src/raft_benchmark.cpp](src/raft_benchmark.cpp#L191-L209)).

### How ReadIndex Works in `RaftNode::Read()`

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant L as Leader
    participant F1 as Follower 1
    participant F2 as Follower 2

    Client->>L: Read(key)
    L->>L: Snapshot term = current_term_, readIndex = commit_index_
    par Quorum Heartbeat Verification (rpc_pool_, 200 ms timeout)
        L->>F1: AppendEntries(term, prevLogIdx, entries={}, leaderCommit=readIndex)
        L->>F2: AppendEntries(term, prevLogIdx, entries={}, leaderCommit=readIndex)
    end
    alt Majority Confirms Active Leadership
        F1-->>L: AppendEntriesReply(success=true)
        Note over L: confirmations (2) >= quorum (2) -> wake condition_variable
        L->>L: Poll until last_applied_ >= readIndex (5 ms intervals)
        L-->>Client: Return state_machine_[key]
    else Quorum Timeout (Partitioned / Deposed Leader)
        Note over L: 200 ms wait expires without majority
        L-->>Client: Return std::nullopt (reject stale read)
    end
```

### Implementation Characteristics & Performance Implications

- **No Log Growth or `Persist()` Rewrite:** Empty heartbeat `AppendEntries` avoid appending to `log_` and rewriting `node_<id>_state.txt`.
- **Per-Read Quorum Check:** Every `Read()` issues one round of peer heartbeats without coalescing/batching multiple concurrent reads.
- **Single-Node & Write-Contention Behavior:** If `peers_.empty()`, `Read()` handles `total_peers == 0` via `*done = true`. Under heavy concurrent write load on 1-thread follower dispatchers, heartbeat `prevLogIndex` (`next_index_[peer] - 1`) and WAL rewrite queues can cause ReadIndex heartbeats to miss the `200 ms` quorum window (observed in the concurrent benchmark below).

---

## Latest Performance Benchmarks

All metrics below were measured directly on **commit `802815a`** using the compiled `Release` binary (`.\build\Release\raft_benchmark.exe`) on Windows with **no synthetic numbers**.

### Measurement Environment

| Parameter | Verified Value |
| :--- | :--- |
| **OS** | Microsoft Windows (`NT 10.0.26200.0`, `AMD64`) |
| **Logical CPUs** | `16` logical processors *(exact CPU model string unavailable in sandboxed WMI)* |
| **Toolchain** | Visual Studio 17 2022 (`Release` configuration), CMake `4.3.2` |
| **Raft Timers** | Election timeout `150–300 ms`, heartbeat `50 ms`, apply loop `10 ms` |
| **Network Model** | In-process `NetworkRouter` (`0 ms` baseline transit delay) |

### 1. Default 3-Node Benchmark (`.\build\Release\raft_benchmark.exe`)

| Metric | Latest Verified Result (`Release`, `802815a`) | Earlier Debug Baseline (`AUDIT.md`, `065e0c5`) | What Is Measured & Method |
| :--- | :--- | :--- | :--- |
| **Write (`Propose`) Throughput** | **117.33 ops/sec** | `106.76 ops/sec` | Rate of `leader->Propose()` calls over `5s` (`log_.push_back` + `Persist()` rewrite + task submit; does **not** block for quorum commit). |
| **ReadIndex Read Throughput** | **16,401.18 ops/sec** | `2,630.08 ops/sec` | Sequential `leader->Read("benchmark_key")` over `5s` (quorum heartbeat check + local `state_machine_` lookup). |
| **Naive Full-Consensus Read Thpt** | **40.91 ops/sec** | `35.01 ops/sec` | `NaiveFullConsensusRead()` over `5s`: proposes dummy write + waits in `50 us` steps until `RunApplyLoop` applies it (`10 ms` tick). |
| **ReadIndex Optimization Speedup** | **400.87x** | `75.12x` | Ratio of `ReadIndex` ops/sec (`16,401.18`) to `NaiveFullConsensusRead` ops/sec (`40.91`). |
| **Leader Election Convergence** | **194.49 ms** *(avg of 10 trials)* | `210.25 ms` *(avg of 10 trials)* | Time from `CrashNode(leader) + leader->Stop()` until another node transitions to `NodeState::Leader` (`1 ms` polling). |

### 2. Extended Reproducible Workloads (`.\build\Release\raft_benchmark.exe --workload all --duration 5 --trials 10`)

| Workload | Throughput / Convergence | Latency Distribution | Process CPU, Memory & Disk I/O |
| :--- | :--- | :--- | :--- |
| **`election` (3 nodes, 10 trials)** | Convergence: **251.99 ms** mean | `min=151.35 ms`, `p50=185.81 ms`, `p95=600.36 ms`, `p99=600.36 ms`, `max=600.36 ms` | Split-vote trial reached `600.36 ms`; all 10 trials recovered. |
| **`heartbeat` (3 nodes, 5s)** | **234** leader RPC attempts (`234` successes, `0` retries) | N/A | `15.62 ms` CPU (`0.31%` of 1 core), `6.26 MB` WS (Peak `6.32 MB`), `0` disk writes. |
| **`cluster3` replication (3 nodes, 5s)** | **42.95 ops/sec** (`215` committed ops) | `Propose`: `p50=1.06 ms`, `p95=5.06 ms`, `p99=8.74 ms`, `max=12.91 ms`<br>`Replication+Apply`: `mean=23.28 ms`, `p50=20.99 ms`, `p95=36.20 ms`, `p99=39.87 ms` | `796.88 ms` CPU (`15.92%` of 1 core), `6.46 MB` WS, `2,573` write ops (`1,522.41 KB`). |
| **`cluster5` replication (5 nodes, 5s)** | **44.72 ops/sec** (`224` committed ops) | `Propose`: `p50=1.15 ms`, `p95=6.34 ms`, `p99=10.74 ms`, `max=16.47 ms`<br>`Replication+Apply`: `mean=22.36 ms`, `p50=17.18 ms`, `p95=34.90 ms`, `p99=40.58 ms` | `1,078.12 ms` CPU (`21.53%` of 1 core), `7.17 MB` WS, `4,484` write ops (`2,749.69 KB`). |
| **`concurrent` (2W + 2R, 5s)** | Writes: **107.43 ops/sec** (`n=551`)<br>ReadIndex: **0.00 ops/sec** (`n=0`) | Write `p50=14.38 ms`, `p95=46.33 ms`, `p99=68.30 ms` | `1,453.12 ms` CPU (`28.33%` of 1 core), `17.90 MB` WS (Peak `17.93 MB`), `4,086` write ops (`4,858.30 KB`). |
| **`failover` (3 nodes, 50 writes)** | Status: **SYNCED** | Catch-up duration: **141.12 ms** | `78.12 ms` CPU (`10.83%` of 1 core), `7.41 MB` WS (Peak `17.93 MB`), `465` write ops (`86.86 KB`). |

> **Honest Interpretation of Results:**
> 1. **Committed Replication vs. Async `Propose`:** Sequential committed writes (`cluster3`: `42.95 ops/sec`, `cluster5`: `44.72 ops/sec`) are bounded by whole-log file rewrites in `Persist()` and the `10 ms` `RunApplyLoop` polling interval.
> 2. **Concurrent ReadIndex Contention (`0.00 ops/sec`):** When 2 unthrottled writer threads saturate `RaftNode::mutex_` and follower `CommandDispatcher(1)` queues with full-log `Persist()` writes, `Read()` heartbeat probes (`prevLogIndex = next_index_[peer] - 1`) miss the `200 ms` quorum window (`Read Index failed: Heartbeat quorum timeout!`).
> 3. **Snapshot Workload:** Explicitly skipped by `raft_benchmark --workload all` because log compaction / `InstallSnapshot` is not implemented.

---

## Fault Tolerance and Reliability

### Implemented Fault-Injection & Resilience Mechanisms

- **Deterministic Partitions & Node Crashes:** `NetworkRouter::SetPartition()` isolates node subgroups (`CanCommunicate()`); `CrashNode()` drops all traffic to/from a node and `Stop()` halts its worker loops.
- **Probabilistic Packet Drops & Latency Spikes:** `SetPacketLoss(p)`, `SetLatencyRange(min, max)`, and `SetLatencySpike(p, delay)` test partial network degradation inside `SimulateTransit()`.
- **Split-Brain Prevention & Term Monotonicity:** Majority quorum enforcement (`peers.size() + 1) / 2 + 1`), per-term single voting (`voted_for_`), and automatic step-down on higher term ensure at most one leader per term.
- **Anti-Hammering Protection:** `PeerCircuitBreaker` opens after `breaker_failure_threshold` consecutive RPC failures, rejects outbound attempts until `breaker_cooldown`, and transitions to `HalfOpen` for single-probe recovery.

### Failure Scenario to Test Mapping ([src/raft_test.cpp](src/raft_test.cpp))

| Google Test Case | Failure / Invariant Simulated | Verified Outcome |
| :--- | :--- | :--- |
| `LeaderElectionSafety` | Initial cold start election across 3 nodes | At most 1 leader elected; leader `term > 0`. |
| `LogReplicationSuccess` | Standard write proposal (`SET key_test value_test`) | All 3 state machines converge to `"value_test"`. |
| `TermClockMonotonicity` | Leader partitioned away (`SetPartition`) triggering new election | Term values on every node remain monotonic (`>=` initial term). |
| `ReadIndexSafety` | Stale partitioned leader queried vs. new majority leader | Stale leader read returns `std::nullopt`; new leader returns `"300"`. |
| `ChaosSplitBrainRecovery` | Old leader isolated, new leader accepts write, partition healed | Old leader steps down to `Follower` and catches up to `"partition_val"`. |
| `ChaosLeaderCrashMidWrite` | Leader crashed (`CrashNode + Stop`) immediately after write, then restarted | Majority elects new leader, commits `"100"`, recovered old leader syncs to `"100"`. |
| `RpcTimeoutAndRetryUnderPacketLoss` | `40%` packet drop probability during 5 writes | Retries triggered (`total_retries > 0`), all 5 keys replicated, `<= 1` leader. |
| `RpcTimeoutOnLatencySpikeAndRecovery` | `100%` `120 ms` latency spike (`> 50 ms` RPC timeout), then `35%` spikes | Stalled read fails with timeouts; reduced spike load recovers via retries without split-brain. |
| `CircuitBreakerTripsOnPartitionAndRecoversAfterCooldown` | Leader isolated (`breaker_failure_threshold=3`), then partition healed | Breaker trips & rejects calls while partitioned; post-heal leader closes all peer breakers and applies `cb_key`. |
| `CombinedChaosPacketLossLatencySpikesAndPartition` | `25%` drops + `25%` `120 ms` spikes + leader isolation simultaneously | Majority commits 4 keys; after heal and leader election `NOOP` barrier, all 3 nodes converge with `0` data loss. |

### Unimplemented Reliability Guarantees (Verified via Code & [AUDIT.md](AUDIT.md))

- **No Crash-Safe WAL / `fsync`:** `Persist()` truncates and rewrites `node_<id>_state.txt` in place without temp-file rename or `fsync`/`FlushFileBuffers`.
- **No True Disk-Restart Recovery Test:** `ChaosLeaderCrashMidWrite` restarts the same in-memory `RaftNode` via `Stop()`/`Start()`; `ReadPersist()` is invoked only inside `RaftNode()` constructor.
- **No Formal History Linearizability Checker:** `ReadIndexSafety` checks sequential partitioned vs. healthy reads, not concurrent overlapping read/write operation histories (Wing-Gong style).
- **No Pre-Vote Protocol:** An isolated node increments `current_term_` on timeouts during partitions, causing a post-heal term bump when rejoining.

---

## Testing and Continuous Integration

### Local Test Suites

1. **Google Test Suite (`raft_test`):** 10 unit/integration/chaos tests compiled with Google Test `v1.14.0` (fetched via CMake `FetchContent`), run locally in both `Debug` (3x repeat, 30/30 passed) and `Release` (10/10 passed) on commit `802815a`.
2. **Standalone Invariant Runner (`raft_engine`):** 4 deterministic verification routines (`TestElectionSafety`, `TestLogMatching`, `TestStateMachineConsistency`, `TestReadIndexSafety`) in [src/main.cpp](src/main.cpp).

### CI Pipeline ([.github/workflows/ci.yml](.github/workflows/ci.yml))

Triggered automatically on every `push` and `pull_request` targeting `main` on `ubuntu-latest`:

```mermaid
flowchart TD
    A["Developer Push / Pull Request (main)"] --> B["GitHub Actions (ubuntu-latest)"]
    B --> C["Checkout Repository (actions/checkout@v4)"]
    C --> D["Install Dependencies (build-essential, cmake)"]
    D --> E["CMake Configuration (cmake -B build -S .)"]
    E --> F["Compile C++17 Targets (cmake --build build)"]
    F --> G["Execute Google Tests (./build/raft_test)"]
    G --> H["CI Result"]
```

*(Note: CI builds with default CMake flags and currently runs `./build/raft_test` without AddressSanitizer/ThreadSanitizer jobs.)*

---

## Build and Installation Guide

### Prerequisites

- C++17 compiler: **MSVC 2017+** (Visual Studio 2022 verified), **GCC 7+**, or **Clang 5+**
- **CMake 3.15+**
- Internet access on initial CMake configure to download Google Test `v1.14.0` via `FetchContent`
- *(Windows ETW profiling only)* Windows 10/11 SDK (`TraceLoggingProvider.h`, `advapi32.lib`, `psapi.lib`), built-in `wpr.exe`, and Windows Performance Analyzer (`wpa.exe` from Windows ADK)

### Windows (PowerShell + MSVC / Visual Studio Build Tools)

```powershell
# Using repository helper scripts
.\scripts\windows\build.ps1 -Configuration Release
.\scripts\windows\build.ps1 -Configuration Debug -Clean

# Or using CMake directly
cmake -B build -S . -DRAFT_ENABLE_ETW=ON
cmake --build build --config Release

# Run Google Tests (10 tests)
.\build\Release\raft_test.exe

# Run standalone invariant suite (4 tests)
.\build\Release\raft_engine.exe

# Run benchmarks / workloads
.\build\Release\raft_benchmark.exe
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10
```

### Linux (GCC / Clang)

```bash
# Install build dependencies (Ubuntu / Debian)
sudo apt-get update && sudo apt-get install -y build-essential cmake

# Configure and build Release
cmake -B build -S . -DCMAKE_BUILD_TYPE=Release
cmake --build build

# Run Google Tests, standalone invariant runner, and benchmarks
./build/raft_test
./build/raft_engine
./build/raft_benchmark
./build/raft_benchmark --workload all --duration 5 --trials 10
```

---

## Performance Profiling and Observability

On Windows (`WIN32` with `-DRAFT_ENABLE_ETW=ON`, enabled by default), the engine registers a lightweight **ETW TraceLogging** provider in [src/raft_etw.h](src/raft_etw.h) and [src/raft_etw.cpp](src/raft_etw.cpp):

- **Provider Name:** `RaftConsensusEngine`
- **Provider GUID:** `{7A3B9C4E-2D1F-4E8A-9C5B-6D4E2F1A8B30}`
- **Keyword Masks (`0x3F`):** Election (`0x01`), Replication (`0x02`), Persistence (`0x04`), RPC (`0x08`), State (`0x10`), Snapshot schema hooks (`0x20`).
- **Active Events:** `LeaderElectionStarted`, `LeaderElectionCompleted`, `HeartbeatSent`, `HeartbeatReceived`, `LogReplicationStarted`, `LogReplicationCompleted`, `LogPersistenceStarted`, `LogPersistenceCompleted`, `NodeStateTransition`, `ReadIndexCompleted`, `RpcRequestProcessed`, `RpcResponseReceived` (guarded by `EtwIsEnabled()` before timing; no-op stubs on Linux). *(Note: `SnapshotCreationStarted`/`Completed` are schema hooks only since snapshotting is unimplemented.)*

### Capturing ETW Traces with WPR & Analyzing in WPA

> Recording ETW kernel/user traces requires an **Administrator PowerShell** session. Generated `.etl` traces are gitignored.

```powershell
# Automated end-to-end build + Full trace (GeneralProfile + FileIO + RaftConsensusEngine) + workloads
.\scripts\windows\profile-raft.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10

# Or manual capture workflow
.\scripts\windows\start-trace.ps1 -Profile Full
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload concurrent -DurationSec 10
.\scripts\windows\stop-trace.ps1 -OutputPath raft-performance.etl

# Open ETL in Windows Performance Analyzer
wpa .\benchmarks\windows\traces\raft-performance.etl
```

In WPA, combine **Computation -> CPU Usage (Precise / Sampled)**, **Storage -> Disk Usage / File I/O** (filtering `node_*_state.txt` rewrite stalls), **Memory -> Working Set**, and **System Activity -> Generic Events** (`Provider Name = RaftConsensusEngine`) to correlate lock contention, WAL persistence stalls, and election/RPC latency spikes. Because RPCs traverse in-process memory via `NetworkRouter`, kernel `Microsoft-Windows-TCPIP` traces do not carry Raft RPC traffic; inspect `RpcRequestProcessed` and `RpcResponseReceived` ETW events instead.

See [docs/windows-performance-profiling.md](docs/windows-performance-profiling.md) for the complete WPR/WPA walkthrough.

---

## Project Structure

```text
raft-consensus-cpp/
├── .github/
│   └── workflows/
│       └── ci.yml                             # GitHub Actions Ubuntu build & Google Test CI
├── benchmarks/
│   └── windows/
│       └── raft-etw.wprp                      # Custom WPR ETW profile for RaftConsensusEngine
├── docs/
│   └── windows-performance-profiling.md       # Detailed WPR, ETW, and WPA profiling manual
├── scripts/
│   └── windows/
│       ├── build.ps1                          # CMake Windows build wrapper (Release / Debug)
│       ├── profile-raft.ps1                   # End-to-end automated WPR + workload profiler
│       ├── run-cluster.ps1                    # Reproducible workload runner with state cleanup
│       ├── start-trace.ps1                    # WPR trace starter (GeneralProfile/FileIO/Full)
│       └── stop-trace.ps1                     # WPR trace finalizer saving .etl output
├── src/
│   ├── circuit_breaker.h                      # Per-peer Closed/Open/HalfOpen circuit breaker
│   ├── command_dispatcher.h                   # Thread-safe FIFO queue + worker pool
│   ├── common.h                               # NodeState, LogEntry, RequestVote & AppendEntries structs
│   ├── main.cpp                               # 4-test standalone Raft invariant binary (raft_engine)
│   ├── network_router.h                       # In-process router & chaos simulator interface
│   ├── network_router.cpp                     # Partitions, crashes, packet loss & latency simulation
│   ├── raft_benchmark.cpp                     # Throughput, ReadIndex, latency percentile & resource workloads
│   ├── raft_command.h                         # RaftCommand base + RPC/outbound command wrappers
│   ├── raft_etw.h                             # ETW keyword masks and tracing function declarations
│   ├── raft_etw.cpp                           # Windows TraceLogging provider (no-op on non-Windows)
│   ├── raft_node.h                            # RaftNode API, RpcConfig, RpcStats & concurrency members
│   ├── raft_node.cpp                          # Core Raft protocol, retries, persistence & RPC handling
│   └── raft_test.cpp                          # 10-test Google Test correctness & chaos suite
├── .gitignore                                 # Ignores build outputs, node_*_state.txt, and *.etl files
├── AUDIT.md                                   # Baseline technical audit (performed at commit 065e0c5)
├── CMakeLists.txt                             # C++17 build definition & Google Test FetchContent config
└── README.md                                  # Project documentation
```

---

## Technical Design Decisions

| Decision | Rationale | Trade-Offs |
| :--- | :--- | :--- |
| **Modern C++17** | Standard `std::thread`, `std::mutex`, `std::condition_variable`, `std::future`, `std::optional`, and `std::chrono::steady_clock` allow deterministic systems control with minimal third-party dependencies. | Manual thread/lifetime management is required compared to actor/async runtimes; multi-process deployment still requires a network transport layer. |
| **Command Pattern (`RaftCommand`)** | Decouples `NetworkRouter` dispatchers from `RaftNode` internals, avoids circular dependencies, and lets synchronous callers wait on `std::future` without holding `RaftNode::mutex_` across RPC transit. | Heap allocation (`std::make_unique`) and `std::promise`/`std::future` synchronization overhead per RPC call. |
| **`CommandDispatcher(1)` Inbound + `rpc_pool_(4)` Outbound** | Serializes inbound `ProcessRequestVote` and `ProcessAppendEntries` execution per node while executing outbound RPC retries/sleeps concurrently off the timer and state-machine lock paths. | A single inbound dispatcher thread can become a queue bottleneck under continuous write bursts, delaying concurrent `ReadIndex` heartbeats (`0.00 ops/sec` observed in `concurrent` workload). |
| **ReadIndex over Log-Replicated Reads** | Eliminates appending dummy log entries and triggering disk rewrites for read queries while still verifying active leadership via quorum heartbeats (`400.87x` speedup in sequential ReadIndex benchmark). | Every `Read()` still pays one peer-quorum heartbeat RTT; no read coalescing/batching or lease optimization is implemented. |
| **Per-Peer `PeerCircuitBreaker`** | Stops `rpc_pool_` threads from repeatedly retrying dead or partitioned peers, preserving worker capacity during partial cluster failures and recovering automatically via `HalfOpen` probing. | Introduces `breaker_cooldown` (`250 ms` default) before retrying a healed peer unless reset on leadership transition. |
| **Windows ETW TraceLogging** | Emits structured Raft telemetry (`DurationUs`, `Term`, `Attempt`, `Status`) alongside OS CPU, context-switch, and File I/O events with an `EtwIsEnabled()` guard and zero Linux dependencies. | Windows-specific capture tooling (`wpr.exe` / `wpa.exe`); Linux performance profiling uses standard tools (e.g., `perf`). |
| **CMake + Google Test (`FetchContent`)** | Reproducible cross-platform builds on MSVC, GCC, and Clang with strict compiler warnings treated as errors (`/W4 /WX`, `-Wall -Wextra -Werror`) and automated CI integration. | First configure requires network access to fetch Google Test `v1.14.0` unless cached offline. |

---

## Current Limitations and Roadmap

### Verified Limitations in Current Source (`802815a`)

- **Whole-Log File Rewrite Without Sync:** `RaftNode::Persist()` truncates and rewrites `node_<id>_state.txt` in place (`O(N)` per write, `O(N^2)` cumulative I/O) without `fsync`/`FlushFileBuffers` or atomic rename.
- **No Constructor-Free Disk Recovery Test:** `ReadPersist()` runs only in `RaftNode::RaftNode()`, and existing recovery tests call `Stop()`/`Start()` on the same in-memory instance rather than reconstructing a new `RaftNode` from disk.
- **In-Process Transport Simulation:** All nodes run in one process via `NetworkRouter`; there is no TCP/gRPC transport, TLS/mTLS, or node authentication.
- **Unbounded Log & Static Membership:** No `InstallSnapshot` compaction (`log_` grows indefinitely) and fixed peer membership configured at startup.
- **Missing Liveness & Client Safeguards:** No Pre-Vote extension against partitioned term inflation, and no client sequence-number deduplication for idempotent retries.
- **Write API Semantics & Sanitizer Coverage:** `Propose()` returns after local append/`Persist()` rather than waiting for quorum commit; CI does not yet run ASan/UBSan/TSan or formal concurrent linearizability history checks.

### Future Roadmap

#### Phase 1: Correctness and Reliability
- [ ] Replace direct `Stop()`/`Start()` crash recovery tests with true destroy-and-reconstruct disk persistence tests verifying `ReadPersist()`
- [ ] Add Pre-Vote RPC phase to prevent partitioned followers from disrupting healthy leaders with inflated terms
- [ ] Wait for quorum commit in synchronous `Propose()` API (or provide async `ProposeAsync` future) and add client request deduplication (`clientId`, `seqNum`)
- [ ] Add GitHub Actions sanitizer CI jobs (`AddressSanitizer`, `UndefinedBehaviorSanitizer`, `ThreadSanitizer`) and concurrent history linearizability tests

#### Phase 2: Storage Engine Improvements
- [ ] Replace `std::ios::trunc` full-log rewrites with an append-only Write-Ahead Log (WAL) + CRC32 checksums and explicit `fsync`/`FlushFileBuffers`
- [ ] Implement log compaction and `InstallSnapshot` RPC (wiring the existing `EtwSnapshotCreation*` hooks)

#### Phase 3: Scalability
- [ ] Implement Joint Consensus / single-server dynamic cluster membership changes
- [ ] Batch concurrent `AppendEntries` payloads and coalesce concurrent `ReadIndex` heartbeats to resolve contention under mixed 2W+2R workloads
- [ ] Replace `NetworkRouter` simulation with an optional pluggable TCP/async socket RPC transport

#### Phase 4: Observability and Performance
- [ ] Eliminate synchronous `std::cout` logging from hot paths and measure end-to-end Linux `perf` flamegraphs
- [ ] Export structured latency histograms and Prometheus-compatible metrics alongside Windows ETW traces

#### Phase 5: Production Engineering
- [ ] Add mutual TLS (mTLS) and node-to-node RPC authentication
- [ ] Separate client RPC server front-end, configuration management, and multi-process deployment packaging

---

## Documentation and References

- **Repository Docs:**
  - [Phase 1 Technical Audit](AUDIT.md) *(baseline source audit performed at commit `065e0c5`)*
  - [Windows Performance Profiling & ETW Guide](docs/windows-performance-profiling.md)
  - [CMake Build Configuration](CMakeLists.txt)
  - [GitHub Actions CI Workflow](.github/workflows/ci.yml)
- **External Technical References:**
  - Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm* (Raft USENIX ATC '14)](https://raft.github.io/raft.pdf)
  - [C++17 Concurrency & Standard Library Reference (`cppreference`)](https://en.cppreference.com/w/cpp/17)
  - [Google Test Documentation](https://google.github.io/googletest/)
  - [CMake Documentation](https://cmake.org/documentation/)
  - [Windows Performance Toolkit (WPR / WPA) Documentation](https://learn.microsoft.com/en-us/windows-hardware/test/wpt/)

---

## Contribution Guidelines

Contributions that improve correctness, benchmark transparency, or storage/networking capabilities are welcome:

1. **Fork and Branch:** Fork the repository and create a focused feature or bugfix branch from `main`.
2. **Coding Standards:** Follow modern C++17 conventions; all code must compile cleanly with zero warnings under `/W4 /WX` (MSVC) and `-Wall -Wextra -Werror` (GCC/Clang).
3. **Verify Before Opening a PR:**
   - Build and pass all 10 tests in `./build/raft_test` (matching CI) and verify `./build/raft_engine`.
   - Do not commit generated artifacts (`build/`, `node_*_state.txt`, or `*.etl` files).
   - Document any modified invariants or measured benchmark changes honestly without fabricating metrics.
4. **Pull Requests & Issues:** Open a pull request describing the root cause or design trade-offs, or file a bug report with reproduction steps and platform/compiler details.
