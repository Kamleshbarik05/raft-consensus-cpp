# raft-consensus-cpp: Production-Grade Raft Consensus Engine in C++

A robust, multi-threaded implementation of the **Raft Consensus Algorithm** in modern C++ (C++17). This engine replicates a key-value database across a distributed group of nodes, ensuring safety, correctness, and linearizable consistency even under adverse network chaos.

---

## 🚀 Advanced Features (FAANG-Grade Optimizations)

To go beyond the standard paper specification, this implementation includes:
1.  **Read Index Optimization (Linearizable Reads)**: Bypasses the expensive log-replication write path for read queries. The leader issues low-cost heartbeat exchanges to confirm its active leadership in real-time, waiting until the local state machine catches up to the `commitIndex` before serving reads.
2.  **Write-Ahead Log & Durability**: Implements non-volatile file-based persistence for `currentTerm`, `votedFor`, and `log[]` states. Upon booting, nodes auto-recover their last committed state prior to a power crash.
3.  **In-Memory Network Chaos Router**: A custom network virtualization layer simulating network latency, packet drops, and split-brain partitions (`SetPartition`) to dynamically verify cluster safety guarantees.
4.  **Asynchronous State Machine Execution**: Concurrency separation that detaches replication consensus logic from database modifications (`SET key value`), optimizing system throughput.

---

## 🛠️ System Architecture

```
                 +-----------------------------------+
                 |           Client Request          |
                 +-----------------+-----------------+
                                   |
                                   v
                 +-----------------+-----------------+
                 |       RaftNode (LEADER)           |
                 |  - State: Leader                  |
                 |  - State Machine: [key-value map] |
                 +--------+-----------------+--------+
                          |                 |
            Heartbeats /  |                 | AppendEntries
            Read Index    |                 | (Log Replication)
                          v                 v
                 +--------+-------+ +-------+--------+
                 |  RaftNode (2)  | |  RaftNode (3)  |
                 |  (Follower)    | |  (Follower)    |
                 +----------------+ +----------------+
```

---

## 🧪 Invariant Validation Suite

The engine includes an automated assertion-testing suite verifying the mathematical safety proofs of the Raft consensus protocol:

1.  **Election Safety**: Verifies that at most one leader is ever elected in a given term.
2.  **Log Matching Invariant**: Verifies that if two logs contain an entry with the same index and term, then they are identical in all preceding entries.
3.  **State Machine Safety**: Verifies that if a node has applied a log entry at a given index to its database, no other server will ever apply a different log entry for that index.
4.  **Read Index Safety**: Verifies that stale leaders partitioned from the majority reject reads (preventing dirty reads) while true leaders serve fresh values.

---

## 📦 How to Build and Run Locally

### Prerequisites
*   A C++ compiler supporting **C++17** (MSVC 2017+, GCC 7+, or Clang 5+)
*   **CMake (v3.15+)** installed

### Step-by-Step Compilation

1.  **Configure CMake**:
    ```bash
    cmake -B build -S .
    ```

2.  **Compile the Project**:
    ```bash
    cmake --build build
    ```

3.  **Run the Validation Suite**:
    *   **On Windows**:
        ```bash
        .\build\Debug\raft_engine.exe
        ```
    *   **On Linux / macOS**:
        ```bash
        ./build/raft_engine
        ```

---

## 📊 Sample Output (Test Suite Run)

```text
===========================================
      Raft Invariant Validation Suite
===========================================

[TEST] Verifying Election Safety...
  [PASS] At most one leader elected in Term 1

[TEST] Verifying Log Matching Invariant...
  [PASS] Log entries matching in term are identical across cluster

[TEST] Verifying State Machine Consistency...
  [PASS] Node 1 State Machine matches Leader exactly
  [PASS] Node 2 State Machine matches Leader exactly
  [PASS] Node 3 State Machine matches Leader exactly

[TEST] Verifying Read Index Linearizable Safety...
[Node 3 - LEADER] Read Index failed: Heartbeat quorum timeout!
  [PASS] Stale leader (Node 3) rejected read request during partition
  [PASS] True leader (Node 2) returned fresh committed value (300)

[SUCCESS] All Raft Safety Invariant Tests Passed Successfully!
```
