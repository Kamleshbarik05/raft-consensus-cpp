# Phase 1 Technical Audit (`raft-consensus-cpp`)

Audit performed against repository commit `065e0c5` with **zero code modifications**. Every claim below is verified directly from source files, `CMakeLists.txt`, `.github/workflows/ci.yml`, `build/CMakeCache.txt`, and commands actually run in this workspace.

---

## Baseline Commands Executed During Audit

### 1. Existing Test Suite (`Debug`)
Command:
```powershell
.\build\Debug\raft_test.exe
```
Summary of raw output:
```text
[==========] Running 6 tests from 1 test suite.
[----------] Global test environment set-up.
[----------] 6 tests from RaftTest
[       OK ] RaftTest.LeaderElectionSafety (1149 ms)
[       OK ] RaftTest.LogReplicationSuccess (1699 ms)
[       OK ] RaftTest.TermClockMonotonicity (3179 ms)
[       OK ] RaftTest.ReadIndexSafety (4050 ms)
[       OK ] RaftTest.ChaosSplitBrainRecovery (5663 ms)
[       OK ] RaftTest.ChaosLeaderCrashMidWrite (5606 ms)
[----------] 6 tests from RaftTest (21350 ms total)

[----------] Global test environment tear-down
[==========] 6 tests from 1 test suite ran. (21350 ms total)
[  PASSED  ] 6 tests.
```

### 2. Existing Benchmark (`Debug`)
Command:
```powershell
.\build\Debug\raft_benchmark.exe
```
Raw summary table from stdout (plus trial outputs):
```text
  Trial 1/10: New leader elected (Node 1) in 258.436 ms
  Trial 2/10: New leader elected (Node 3) in 160.928 ms
  Trial 3/10: New leader elected (Node 1) in 270.485 ms
  Trial 4/10: New leader elected (Node 3) in 154.733 ms
  Trial 5/10: New leader elected (Node 1) in 283.41 ms
  Trial 6/10: New leader elected (Node 3) in 195.722 ms
  Trial 7/10: New leader elected (Node 1) in 248.206 ms
  Trial 8/10: New leader elected (Node 3) in 128.519 ms
  Trial 9/10: New leader elected (Node 1) in 245.606 ms
  Trial 10/10: New leader elected (Node 3) in 156.459 ms

========================================================================
                         RAFT ENGINE BENCHMARK RESULTS                  
========================================================================
  Metric                          | Value                              
----------------------------------+-------------------------------------
  Write (Propose) Throughput      | 106.76 ops/sec
  ReadIndex (Optimized) Read Thpt | 2630.08 ops/sec
  Naive Full-Consensus Read Thpt  | 35.01 ops/sec
  ReadIndex Optimization Speedup  | 75.12x
  Leader Election Convergence     | 210.25 ms (avg of 10 trials)
========================================================================
```
*(Note: `Test-Path "build\Release"` returned `False`; no Release binary exists yet.)*

---

## 1. Persistence

- **Are `currentTerm`, `votedFor`, and the `log` written to disk?**
  - **Yes, via `std::ofstream`.** `RaftNode::Persist()` (`src/raft_node.cpp:405-416`) opens `node_<id>_state.txt` with `std::ios::trunc` and writes:
    1. `current_term_` and `voted_for_` (`src/raft_node.cpp:409`)
    2. `log_.size() - 1` (`src/raft_node.cpp:410`, excluding the 0-index dummy entry)
    3. Every `log_[i].term` and `log_[i].command` for `i = 1 .. log_.size() - 1` (`src/raft_node.cpp:411-413`)
  - **Call sites**:
    - `RaftNode::Propose()` (`src/raft_node.cpp:70`) before `ReplicateLogs()`
    - `RaftNode::TransitionToFollower()` (`src/raft_node.cpp:207`) (invoked by `ProcessRequestVote` at `:495` and `ProcessAppendEntries` at `:532` on higher terms)
    - `RaftNode::TransitionToCandidate()` (`src/raft_node.cpp:215`)
    - `RaftNode::ProcessRequestVote()` (`src/raft_node.cpp:510`) after setting `voted_for_`
    - `RaftNode::ProcessAppendEntries()` (`src/raft_node.cpp:570`) when `log_changed` is true
  - **Durability / format weaknesses**:
    - `std::ios::trunc` overwrites the state file in place instead of using an append-only WAL or write-temp-then-atomic-rename. A crash mid-write after truncation destroys the state file.
    - Every `Persist()` rewrites the entire log from index 1 (`O(N)` per write).
    - `ReadPersist()` (`src/raft_node.cpp:432-443`) parses entries line-by-line, assuming commands contain no newline characters.

- **Is `fsync` / `fdatasync` (or equivalent) called before a node replies to `RequestVote` / `AppendEntries`?**
  - **No.** `RaftNode::Persist()` (`src/raft_node.cpp:414`) only calls `out.close()`. That flushes C++ user-space stream buffers to the OS page cache, **not** to physical non-volatile storage. There is no POSIX `fsync()`/`fdatasync()` and no Windows `FlushFileBuffers()`/`_commit()`.

- **Does a restarted node reload its state?**
  - **Only when a brand-new `RaftNode` instance is constructed, not on `Stop()`/`Start()`.**
  - `RaftNode::ReadPersist()` (`src/raft_node.cpp:418-449`) is called only in `RaftNode::RaftNode()` (`src/raft_node.cpp:22`), not in `RaftNode::Start()` (`src/raft_node.cpp:35-42`).
  - When a new `RaftNode` is constructed with an existing `node_<id>_state.txt`, it reloads `current_term_`, `voted_for_`, and `log_`, while `commit_index_` and `last_applied_` start at `0` (`src/raft_node.cpp:15`) and `state_machine_` starts empty until a leader sends `leaderCommit` and `RunApplyLoop()` replays entries `1..commit_index_`.
  - When an existing `RaftNode` instance is stopped via `Stop()` and restarted via `Start()`, it retains its in-memory state instead of reloading from disk.

- **Is there a test for restart recovery?**
  - **No true disk-reload restart test exists.**
  - `RaftTest.ChaosLeaderCrashMidWrite` (`src/raft_test.cpp:224-263`) calls `router.CrashNode(leader_id); initial_leader->Stop();` (`:236-237`) and later `router.RecoverNode(leader_id); initial_leader->Start();` (`:256-257`) on the **same in-memory `RaftNode` object**. Neither `src/raft_test.cpp` nor `src/main.cpp` destroys a `RaftNode` and constructs a fresh `RaftNode` to verify `ReadPersist()` recovery from `node_<id>_state.txt`.
  - Similarly, `MeasureElectionConvergence()` in `src/raft_benchmark.cpp:99-104` calls `std::remove(filename.c_str())` and then restarts the same in-memory `leader->Start()` object.

---

## 2. Concurrency Model

- **Threads that exist**:
  1. Per `RaftNode` (started in `RaftNode::Start()`, `src/raft_node.cpp:35-42`, and constructor `:16`):
     - `election_thread_` (`src/raft_node.cpp:39`): runs `RunElectionTimer()` (`:234-253`), waking every `10 ms` (`:251`).
     - `heartbeat_thread_` (`src/raft_node.cpp:40`): runs `RunHeartbeatTimer()` (`:293-306`), waking every `50 ms` (`:304`).
     - `apply_thread_` (`src/raft_node.cpp:41`): runs `RunApplyLoop()` (`:373-403`), waking every `10 ms` (`:401`).
     - `CommandDispatcher::workers_[0]` (`src/command_dispatcher.h:16-19, 44-60`): 1 worker thread per node (`std::make_unique<CommandDispatcher>(1)` at `src/raft_node.cpp:16`).
  2. Ephemeral detached `std::thread(...).detach()` threads spawned per peer on RPCs:
     - `RaftNode::Read()` (`src/raft_node.cpp:111-129`): 1 detached thread per peer per `Read()` call.
     - `RaftNode::StartElection()` (`src/raft_node.cpp:265-289`): 1 detached thread per peer per election.
     - `RaftNode::ReplicateLogs()` (`src/raft_node.cpp:326-369`): 1 detached thread per peer on every `Propose()` AND every `50 ms` heartbeat.
  3. Caller/driver threads (`main`, GoogleTest runner, benchmark loop) invoking `Propose()`, `Read()`, `GetState()`, `Stop()`, etc.

- **Mutexes and protected state**:
  - `RaftNode::mutex_` (`src/raft_node.h:88`): protects `running_`, `current_term_`, `voted_for_`, `log_`, `commit_index_`, `last_applied_`, `next_index_`, `match_index_`, `state_machine_`, `state_`, `last_heartbeat_time_`, `election_timeout_`, and file writes in `Persist()`.
  - `CommandDispatcher::mutex_` (`src/command_dispatcher.h:63`): protects `queue_` and `stop_`, paired with `cv_`.
  - `NetworkRouter::mutex_` (`src/network_router.h:42`): protects `nodes_`, `crashed_nodes_`, `partition_map_`.
  - Local `mtx` (`std::shared_ptr<std::mutex>`) in `RaftNode::Read()` (`src/raft_node.cpp:94`): protects `*done` and coordinates `cv->wait_for` (`:133-134`), alongside `std::atomic<int> confirmations` (`:93`).

- **What `CommandDispatcher` serializes**:
  - `HandleRequestVote()` (`src/raft_node.cpp:465-470`) and `HandleAppendEntries()` (`src/raft_node.cpp:472-481`) wrap incoming RPCs into `RequestVoteCommand`, `HeartbeatCommand`, or `AppendEntriesCommand` (`src/raft_command.h:19-58`), push them to `dispatcher_`, and block on `future.get()`.
  - With `num_threads = 1`, `CommandDispatcher` serializes **incoming `ProcessRequestVote` and `ProcessAppendEntries` executions** on a node with respect to one another.
  - **What it does NOT serialize**: `RunElectionTimer()`, `RunHeartbeatTimer()`, `RunApplyLoop()`, `Propose()`, `Read()`, and outgoing RPC reply handlers do **not** go through `CommandDispatcher`; they directly acquire `RaftNode::mutex_`.

- **Identified deadlock, data-race, and concurrency hazards**:
  1. **Use-after-free / dangling `this` and `router_` from detached threads (`src/raft_node.cpp:111-129, 265-289, 326-369`)**:
     - Detached RPC threads capture raw `this` (and access `this->router_`, `this->mutex_`).
     - `RaftNode::Stop()` (`src/raft_node.cpp:44-59`) joins `election_thread_`, `heartbeat_thread_`, and `apply_thread_`, and `~RaftNode()` destroys `dispatcher_`, **but detached RPC threads are untracked and unjoined**.
     - If a `RaftNode` or `NetworkRouter` is destroyed while a detached thread is still in flight (e.g., after `Read()` returns on the `200 ms` timeout at `:134` or after `Stop()`/`TearDown()`), dereferencing `this` or `router_` is undefined behavior.
  2. **In-flight RPC execution after `CrashNode()` / `Stop()` (`src/network_router.cpp:61-99`)**:
     - `NetworkRouter` releases `NetworkRouter::mutex_` before calling `target->HandleRequestVote(args)` (`:76`) or `target->HandleAppendEntries(args)` (`:96`).
     - If `CrashNode(id)` and `Stop()` are called after `CanCommunicate()` already passed, the in-flight RPC still submits to `target->dispatcher_` and executes `Process*()` on the stopped node, mutating `log_`, `state_`, and `node_<id>_state.txt` after `Stop()` returned.
  3. **Out-of-order `AppendEntries` reply races (`src/raft_node.cpp:343-366`)**:
     - Because `ReplicateLogs()` spawns an independent detached thread every `50 ms` and on every `Propose()` with no request sequence number or per-peer in-flight gate, a delayed earlier reply arriving after a newer reply can:
       - Overwrite `match_index_[peer]` backward (`match_index_[peer] = reply->matchIndex;` at `:345`, without `std::max`).
       - Decrement `next_index_[peer]` (`next_index_[peer]--;` at `:364`) after a newer RPC already advanced it.
  4. **Lock-ordering safety during normal execution**:
     - No AB-BA lock cycle occurs between nodes during normal RPC execution because `RaftNode::mutex_` is never held across `router_->Send*()`, `NetworkRouter::mutex_` is released before invoking `target->Handle*()`, and `CommandDispatcher::mutex_` is released before calling `cmd->execute()` (`src/command_dispatcher.h:55-58`).
     - Note: `Propose()`, `RunElectionTimer()`, `RunHeartbeatTimer()`, and `StartElection()` invoke `ReplicateLogs()`/`StartElection()`/`SendHeartbeats()` while holding `RaftNode::mutex_`, which is safe only because those functions immediately copy state and offload network calls onto detached threads.
  5. **Minor edge case in `Read()` (`src/raft_node.cpp:89, 102-109, 134`)**:
     - For a 1-node cluster (`peers_.empty()`), `done` starts `false` and the `for (int peer : peers_)` loop never runs, so `Read()` always times out after `200 ms` and returns `std::nullopt`.
     - If `state_ != Leader || current_term_ != term` triggers inside the peer loop (`:104-106`), `Read()` returns early while already-spawned threads for earlier peers remain detached.

---

## 3. Network Layer

- **Process and transport model**:
  - **Single-process in-memory simulation.** There are **no** separate OS processes, **no** TCP/UDP sockets, and **no** serialization over the wire (`CMakeLists.txt`, `src/network_router.h`, `src/network_router.cpp`).
- **How communication and faults are simulated**:
  - **Messages**: `NetworkRouter` maps `int nodeId -> RaftNode*` in `nodes_` (`src/network_router.h:43`). `SendRequestVote()` (`src/network_router.cpp:61-79`) and `SendAppendEntries()` (`:81-99`) invoke `target->HandleRequestVote(args)` (`:76`) and `target->HandleAppendEntries(args)` (`:96`) directly in memory.
  - **Node crashes**: `CrashNode(id)` / `RecoverNode(id)` (`src/network_router.cpp:11-19`) insert/erase `id` in `crashed_nodes_`. When crashed, `CanCommunicate()` returns `false` and `Send*` returns `std::nullopt`.
  - **Partitions**: `SetPartition(groups)` / `HealPartition()` (`src/network_router.cpp:26-39`) map `node_id -> group_id` in `partition_map_`. `CanCommunicate()` (`:48-56`) drops 100% of cross-group RPCs by returning `std::nullopt`.
  - **Delays, probabilistic packet loss, and latency spikes**: **Not implemented.** There is no `sleep_for`, latency jitter, or random drop logic anywhere in `src/network_router.cpp`. Only deterministic 100% blocking via `CrashNode` and `SetPartition` exists.

---

## 4. ReadIndex

- **Does a new leader commit a no-op entry from its own term before serving `ReadIndex` reads?**
  - **No.**
  - `RaftNode::TransitionToLeader()` (`src/raft_node.cpp:220-228`) only sets `state_ = NodeState::Leader` and initializes `next_index_` / `match_index_`. It does **not** append or commit a no-op entry in `current_term_`.
  - `RaftNode::Read()` (`src/raft_node.cpp:77-160`) sets `readIndex = commit_index_` (`:88`) without checking whether the leader has committed an entry from `current_term_` (`log_[commit_index_].term == current_term_`).
  - **Consequence**: Per Raft (Ongaro dissertation Section 6.4), a newly elected leader whose `commit_index_` has not yet caught up via a current-term commit could serve a `ReadIndex` read with a stale `commit_index_` before any new write occurs in the new term.

- **Is leadership confirmed with a quorum heartbeat for every read (or batch of reads)?**
  - **For every individual read.** Each `RaftNode::Read()` call (`src/raft_node.cpp:92-139`) spawns `peers_.size()` detached threads sending empty `AppendEntriesArgs` (`entries = {}`) and waits up to `200 ms` on `cv->wait_for` (`:134`) for `confirmations >= votes_needed`. There is no read batching/coalescing.
  - After quorum confirmation, `Read()` waits until `last_applied_ >= readIndex` (`:142-158`), polling every `5 ms` (`:157`) while `RunApplyLoop()` polls every `10 ms` (`:401`).

---

## 5. Missing Raft Features

1. **Snapshots and log compaction (`InstallSnapshot` RPC)**: **Missing.** `log_` (`src/raft_node.h:94`) grows without bound in RAM and in `node_<id>_state.txt`.
2. **Dynamic membership changes (Joint Consensus / single-server changes)**: **Missing.** `peers_` is fixed in `RaftNode::RaftNode()` (`src/raft_node.h:25, 84`).
3. **Client request deduplication (client ID + sequence number)**: **Missing.** `Propose(const std::string& command)` (`src/raft_node.cpp:62`) accepts raw strings with no deduplication table.
4. **No-op entry on leader election**: **Missing** (`src/raft_node.cpp:220-228`).
5. **Pre-Vote protocol**: **Missing.** An isolated node increments `current_term_` on every election timeout (`src/raft_node.cpp:213`) and forces a healthy leader to step down when the partition heals.

---

## 6. What the "Linearizability" Test Actually Verifies

- **Location**: `RaftTest.ReadIndexSafety` (`src/raft_test.cpp:137-180`) and `TestReadIndexSafety()` (`src/main.cpp:171-256`).
- **What it actually executes**:
  1. Elects `initial_leader`, proposes `"SET key_s 100"`, sleeps `300 ms`.
  2. Isolates `initial_leader` via `router.SetPartition({{stale_leader_id}, majority})` and sleeps `2 s` for a new leader (`new_leader`).
  3. Proposes `"SET key_s 300"` on `new_leader` and sleeps `300 ms`.
  4. Asserts `initial_leader->Read("key_s")` returns `std::nullopt`, and `new_leader->Read("key_s")` returns `"300"`.
- **What this verifies**: One sequential stale-leader isolation case (a partitioned old leader fails its `200 ms` heartbeat quorum check and rejects a read instead of returning `"100"`, while the new majority leader returns `"300"`).
- **What it does NOT verify**:
  - It does **not** record concurrent/overlapping operation histories (`invoke`/`return` timestamps) or run a formal linearizability checker (e.g., Wing-Gong).
  - It does **not** test a newly elected leader serving `Read()` before any write in the new term (missing no-op).
  - It does **not** test concurrent writes and reads, or leadership loss between passing the heartbeat check (`:134`) and reading `state_machine_` (`:150`).

---

## 7. Benchmark Build Type and Write-Throughput Bottlenecks

- **Build type used**:
  - **Debug (unoptimized).**
  - `README.md:74-92` builds with `cmake -B build -S .` and `cmake --build build`, and runs `.\build\Debug\raft_benchmark.exe`.
  - `build/CMakeCache.txt:32, 403` confirms generator `Visual Studio 17 2022` with Debug flags `/Zi /Ob0 /Od /RTC1`. `build\Release` does not exist.
  - `.github/workflows/ci.yml:22-25` runs `cmake -B build -S .` without `-DCMAKE_BUILD_TYPE=Release`, which uses unoptimized `-O0` on Ubuntu Make.

- **What limits write throughput (and what `Benchmark 1/3` measures)**:
  1. **Critical measurement caveat**: `RaftNode::Propose()` (`src/raft_node.cpp:62-74`) returns `true` **immediately** after `log_.push_back()`, `Persist()`, and launching detached `ReplicateLogs()` threads — it does **not** wait for quorum replication or commit. Thus `Benchmark 1/3` (`src/raft_benchmark.cpp:157-169`) measures local leader append + `Persist()` + stdout + thread spawn rate, **not** end-to-end committed write throughput. (By contrast, `NaiveFullConsensusRead` at `src/raft_benchmark.cpp:24-42` busy-waits in `50 us` steps until `RunApplyLoop()` applies the dummy write every `10 ms`.)
  2. **Whole-log truncation & rewrite in `Persist()` (`src/raft_node.cpp:405-416`)**: Opens `node_<id>_state.txt` with `std::ios::trunc` and rewrites all `1..log_.size()-1` entries on every `Propose()` (and on every follower in `ProcessAppendEntries()`), making `N` writes cost `O(N^2)` cumulative disk bytes/formatting.
  3. **Synchronous `std::cout << ... << std::endl` on the hot path** (`src/raft_node.cpp:68, 357, 392, 566, 576`), flushing stdout on every write, append, commit update, and state-machine apply.
  4. **Per-write detached thread spawning (`src/raft_node.cpp:326-369`)**: Spawns 2 OS threads per `Propose()` (plus 2 every `50 ms` heartbeat) instead of reusing persistent worker threads or a pooled RPC queue.
  5. **Debug compiler flags** (`/Od /RTC1` runtime checks in MSVC Debug).
