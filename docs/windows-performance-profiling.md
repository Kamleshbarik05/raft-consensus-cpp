# Windows Performance Profiling & ETW Guide (`raft-consensus-cpp`)

This guide explains how to build, run, record **Windows Performance Recorder (WPR)** traces, inspect **ETW TraceLogging** events, and analyze bottlenecks in **Windows Performance Analyzer (WPA)** on Windows 10/11.

---

## 1. Prerequisites & Tooling Installation

### Required Visual Studio & SDK Components
Install **Visual Studio 2022** (or **Build Tools for Visual Studio 2022**) with the **Desktop development with C++** workload, including:
- **MSVC v143+ x64/x86 build tools** (C++17 support)
- **Windows 10/11 SDK** (provides `TraceLoggingProvider.h`, `advapi32.lib`, and `psapi.lib`; verified with SDK `10.0.26100.0`)
- **CMake 3.15+** (either standalone or Visual Studio's CMake component)
- **PowerShell 5.1+** (built into Windows) or PowerShell 7+

### Windows Performance Recorder (WPR) & Windows Performance Analyzer (WPA)
- **`wpr.exe` (Recorder)**: Built into Windows 10/11 (`C:\Windows\System32\wpr.exe`). Requires an **Administrator** PowerShell session to start/stop ETW kernel and user-mode sessions.
- **`wpa.exe` (Analyzer)**: Included in the **Windows Performance Toolkit (WPT)** inside the **Windows Assessment and Deployment Kit (Windows ADK)**:
  1. Download and run the Windows ADK installer from Microsoft.
  2. Select **Windows Performance Toolkit** (you do not need the other ADK features).
  3. After installation, `wpa.exe` is typically located at:
     `C:\Program Files (x86)\Windows Kits\10\Windows Performance Toolkit\wpa.exe`

---

## 2. Building the Raft Engine on Windows

The project uses CMake (`CMakeLists.txt`) with `RAFT_ENABLE_ETW=ON` enabled by default on `WIN32`.

### Using the PowerShell build script
```powershell
# Release build (optimized /O2, recommended for profiling)
.\scripts\windows\build.ps1 -Configuration Release

# Debug build (unoptimized /Od with full PDB symbols)
.\scripts\windows\build.ps1 -Configuration Debug

# Clean rebuild
.\scripts\windows\build.ps1 -Configuration Release -Clean
```

### Using raw CMake commands
```powershell
cmake -B build -S . -DRAFT_ENABLE_ETW=ON
cmake --build build --config Release
```

Built executables are placed under `build\Release\` (or `build\Debug\`):
- `raft_engine.exe`: 4-test invariant validation sanity suite
- `raft_benchmark.exe`: Throughput, latency percentiles, failover convergence, and reproducible profiling workloads
- `raft_test.exe`: 10-test Google Test suite (includes chaos packet loss, latency spikes, partitions, and circuit breaker tests)

---

## 3. Running Reproducible Raft Workloads

Use `scripts\windows\run-cluster.ps1` or invoke `raft_benchmark.exe` directly:

```powershell
# Run all profiling workloads sequentially (3-node, 5-node, election, heartbeat, replication, concurrent, failover)
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10

# Individual workloads
.\scripts\windows\run-cluster.ps1 -Workload cluster3 -DurationSec 5
.\scripts\windows\run-cluster.ps1 -Workload cluster5 -DurationSec 5
.\scripts\windows\run-cluster.ps1 -Workload election -Trials 15
.\scripts\windows\run-cluster.ps1 -Workload heartbeat -DurationSec 5
.\scripts\windows\run-cluster.ps1 -Workload concurrent -DurationSec 5
.\scripts\windows\run-cluster.ps1 -Workload failover
.\scripts\windows\run-cluster.ps1 -Workload default
.\scripts\windows\run-cluster.ps1 -Workload engine
```

> **Note on Snapshotting**: Log compaction / snapshotting (`InstallSnapshot`) is **not implemented** in this engine. The `all` workload prints an explicit notice skipping snapshot generation rather than fabricating metrics.

---

## 4. Recording ETW Traces with Windows Performance Recorder (WPR)

### Automated End-to-End Profiling (Run in Administrator PowerShell)
```powershell
.\scripts\windows\profile-raft.ps1 -Configuration Release -Workload all -DurationSec 5 -Trials 10
```
By default, this builds `Release`, starts WPR with the `Full` profile (`GeneralProfile` + `FileIO` + `benchmarks\windows\raft-etw.wprp!RaftConsensus.Verbose`), runs the workload, stops WPR in a `finally` block, and writes `benchmarks\windows\traces\raft-performance.etl` (gitignored).

### Manual Start / Stop Commands (Administrator PowerShell)
```powershell
# 1. Start tracing (Full = GeneralProfile + FileIO + RaftConsensusEngine ETW events)
.\scripts\windows\start-trace.ps1 -Profile Full

# Or start built-in GeneralProfile only:
# wpr -start GeneralProfile -filemode

# 2. Run any workload or test suite
.\scripts\windows\run-cluster.ps1 -Configuration Release -Workload concurrent -DurationSec 10

# 3. Stop tracing and save ETL file
.\scripts\windows\stop-trace.ps1 -OutputPath raft-performance.etl
```

### What Each WPR Profile Captures (Verified via `wpr -profiledetails`)
| Profile Name | System Keywords / Providers Enabled | What Is **Not** Included |
| :--- | :--- | :--- |
| `GeneralProfile` | `CpuConfig`, `CSwitch`, `DiskIO`, `DiskIOInit`, `SampledProfile`, `ReadyThread`, `MemoryInfo`, `MemoryInfoWS`, `HardFaults` | Does **not** enable `FileIO` (`FileWrite`/`FileFlush`), `Microsoft-Windows-TCPIP`, or `RaftConsensusEngine`. |
| `FileIO` | `FileIO`, `FileIOInit`, `DiskIO`, plus FileCreate/FileWrite/FileFlush/FileClose stacks | Does **not** include `SampledProfile` or `CSwitch`. |
| `Network` | `Microsoft-Windows-TCPIP`, `Microsoft-Quic`, `Microsoft-Windows-Networking-Correlation` + `GeneralProfile` base | Does **not** show in-process `NetworkRouter` RPCs (see Section 6). |
| `RaftCustom` (`benchmarks\windows\raft-etw.wprp`) | `RaftConsensusEngine` (`{7A3B9C4E-2D1F-4E8A-9C5B-6D4E2F1A8B30}`, Keywords `0x3F`, Level `5`) | No OS kernel CPU/Disk providers by itself. |
| `Full` (recommended) | `GeneralProfile` + `FileIO` + `RaftConsensusEngine` (`raft-etw.wprp`) | Does not enable `Heap` or `Network` unless passed explicitly. |

---

## 5. Application ETW Instrumentation (`RaftConsensusEngine`)

Defined in [src/raft_etw.h](file:///d:/Raft_project/src/raft_etw.h) and [src/raft_etw.cpp](file:///d:/Raft_project/src/raft_etw.cpp) using Windows **TraceLogging**:
- **Provider Name**: `RaftConsensusEngine`
- **Provider GUID**: `{7A3B9C4E-2D1F-4E8A-9C5B-6D4E2F1A8B30}`
- **Zero-overhead guard**: Calls check `EtwIsEnabled(keyword)` (`TraceLoggingProviderEnabled`) before measuring timestamps or marshaling fields, and compile to no-ops on Linux/non-Windows.

| Event Name | Keyword Mask | Key Fields Recorded | Status |
| :--- | :--- | :--- | :--- |
| `LeaderElectionStarted` | `0x01` | `NodeId`, `Term`, `LastLogIndex`, `LastLogTerm` | Active |
| `LeaderElectionCompleted` | `0x01` | `NodeId`, `Term`, `Won`, `VotesReceived`, `DurationUs` | Active |
| `HeartbeatSent` | `0x0A` | `NodeId`, `PeerId`, `Term`, `CommitIndex`, `DurationUs`, `Success` | Active |
| `HeartbeatReceived` | `0x0A` | `NodeId`, `LeaderId`, `Term`, `CommitIndex`, `DurationUs`, `Success` | Active |
| `LogReplicationStarted` | `0x02` | `NodeId`, `PeerId`, `Term`, `PrevLogIndex`, `EntryCount` | Active |
| `LogReplicationCompleted` | `0x02` | `NodeId`, `PeerId`, `Term`, `MatchIndex`, `EntryCount`, `DurationUs`, `Success` | Active |
| `LogPersistenceStarted` | `0x04` | `NodeId`, `Term`, `LogSize` | Active |
| `LogPersistenceCompleted` | `0x04` | `NodeId`, `Term`, `LogSize`, `DurationUs`, `Success` | Active |
| `NodeStateTransition` | `0x10` | `NodeId`, `OldState`, `NewState`, `Term` | Active |
| `ReadIndexCompleted` | `0x18` | `NodeId`, `Term`, `ReadIndex`, `DurationUs`, `Success` | Active |
| `RpcRequestProcessed` | `0x08` | `NodeId`, `RpcType`, `Term`, `DurationUs`, `Accepted` | Active |
| `RpcResponseReceived` | `0x08` | `NodeId`, `PeerId`, `RpcType`, `Term`, `Attempt`, `DurationUs`, `Status` | Active |
| `SnapshotCreationStarted` / `Completed` | `0x20` | `NodeId`, `Term`, `LastIncludedIndex`, `DurationUs`, `Success` | Schema hook only (snapshotting not implemented) |

---

## 6. Analyzing ETL Traces in Windows Performance Analyzer (WPA)

### 1. Opening the Trace
```powershell
wpa .\benchmarks\windows\traces\raft-performance.etl
```
*(Or launch **Windows Performance Analyzer** from the Start Menu and open the `.etl` file via **File -> Open**.)*
To resolve C++ function names in call stacks, build with PDB symbols (`Debug` or `RelWithDebInfo`), configure **Trace -> Configure Symbol Paths** to include `D:\Raft_project\build\Debug` (or `Release`) plus `srv*C:\Symbols*https://msdl.microsoft.com/download/symbols`, and click **Trace -> Load Symbols**.

### 2. Inspecting CPU Usage (Precise / Context Switches)
- **Requires**: `GeneralProfile`, `CPU`, or `Full`.
- Open **Computation -> CPU Usage (Precise) -> Utilization by Process, Thread**.
- Filter to `raft_benchmark.exe` (or `raft_engine.exe`). Inspect `Wait (us)` vs `Usage (us)` and **NewThread / ReadyThread** call stacks to spot lock contention on `RaftNode::mutex_` or `CommandDispatcher::mutex_` and polling wakeups in `RunElectionTimer` (10 ms) / `RunApplyLoop` (10 ms).

### 3. Inspecting CPU Usage (Sampled)
- **Requires**: `GeneralProfile`, `CPU`, or `Full`.
- Open **Computation -> CPU Usage (Sampled) -> Utilization by Process, Stack**.
- Expand the flame/call tree for `raft_benchmark.exe` to find hot CPU functions (e.g., `std::ostream` formatting in `Persist()`, `std::cout` console I/O, or `ProcessAppendEntries` vector copies).

### 4. Inspecting Disk Usage
- **Requires**: `GeneralProfile`, `DiskIO`, or `Full`.
- Open **Storage -> Disk Usage -> Disk Usage by Process**.
- Examine `Read/Write` throughput, `IO Time`, and `Disk Service Time` caused by synchronous `node_<id>_state.txt` rewrites.

### 5. Inspecting File I/O
- **Requires**: `FileIO` profile (included in `Full`; **not** included in standalone `GeneralProfile`).
- Open **Storage -> File I/O -> File I/O Counts by Process, Path, Type**.
- Filter paths containing `node_1_state.txt`, `node_2_state.txt`, `node_3_state.txt`. Inspect `Create`, `Write`, `SetInfo`, and `Close` latencies to quantify `RaftNode::Persist()` overhead (`std::ios::trunc` rewrites).

### 6. Inspecting Memory Usage
- **Requires**: `GeneralProfile` or `Full` (for Working Set / Page Faults). For per-allocation call stacks, additionally record with `-Profile Heap`.
- Open **Memory -> Working Set** and **Memory -> Hard Faults** to track resident memory growth as `log_` grows over long replication runs.

### 7. Investigating Networking Activity
- **Requires**: `Network` profile (`Microsoft-Windows-TCPIP`) for kernel socket I/O.
- **Important architectural caveat**: This repository dispatches Raft RPCs **in-process** through `NetworkRouter` (`src/network_router.cpp`), not over OS TCP/UDP sockets. Consequently, `Microsoft-Windows-TCPIP` will **not** show Raft RPC packets. To analyze RPC timing, drops, retries, and circuit-breaker rejections, use the `RaftConsensusEngine` ETW events (`RpcRequestProcessed`, `RpcResponseReceived`, `HeartbeatSent`, `HeartbeatReceived`) under **System Activity -> Generic Events**.

### 8. Correlating Raft ETW Events with System Performance
1. Drag **System Activity -> Generic Events** onto the WPA Analysis tab.
2. In the table, filter `Provider Name` to `RaftConsensusEngine`.
3. Group by `Task Name` / `Event Name`, `NodeId`, `Term`, and expose columns `DurationUs`, `LogSize`, `EntryCount`, `Attempt`, `Status`.
4. Select a latency spike interval in **Generic Events** (e.g., a slow `LogPersistenceCompleted` or `LeaderElectionCompleted` span), right-click -> **Zoom**, and inspect the synchronized **CPU Usage (Sampled)** and **File I/O** graphs in that exact window.

---

## 7. Identifying Bottlenecks per Raft Subsystem

| Raft Subsystem | ETW Events to Inspect | Correlated System Graph | Typical Bottleneck Signature |
| :--- | :--- | :--- | :--- |
| **Leader Election** | `LeaderElectionStarted`, `LeaderElectionCompleted`, `NodeStateTransition` | `CPU Usage (Precise)` (`ReadyThread`) | Multiple `Candidate` transitions in consecutive terms (split votes) or long `DurationUs` (>300 ms). |
| **Log Replication** | `LogReplicationStarted`, `LogReplicationCompleted` | `CPU Usage (Sampled)` + `File I/O` | Growing `DurationUs` as `PrevLogIndex` rises, or follower `Persist()` slowing `ProcessAppendEntries`. |
| **Heartbeat Processing** | `HeartbeatSent`, `HeartbeatReceived` | `CPU Usage (Precise)` | High wakeup rate from 50 ms `RunHeartbeatTimer` or delayed `RpcRequestProcessed` on `CommandDispatcher`. |
| **Persistent Storage** | `LogPersistenceStarted`, `LogPersistenceCompleted` | `File I/O` + `Disk Usage` | `DurationUs` growing linearly with `LogSize` because `Persist()` truncates and rewrites all `1..N` entries. |
| **Snapshot Generation** | `SnapshotCreationStarted` / `Completed` | N/A | Not applicable yet; log compaction is unimplemented (monotonically growing `LogSize`). |
| **RPC / Network Chaos** | `RpcResponseReceived`, `RpcRequestProcessed` | `CPU Usage (Precise)` | High `Attempt > 1` counts, `Status="TimeoutOrDrop"`, or `Status="CircuitOpen"` when a peer trips the breaker. |

---

## 8. Troubleshooting

- **`WPR trace recording requires Administrator privileges`**: Re-open PowerShell using **Run as Administrator**, or pass `-SkipTrace` to `profile-raft.ps1` to run builds/workloads without ETW capture.
- **`A WPR recording session is already active`**: Run `.\scripts\windows\stop-trace.ps1` or cancel the orphaned session with `wpr -cancel`.
- **`wpa.exe was not found`**: Install **Windows Performance Toolkit** from the Microsoft Windows ADK. You can still record `.etl` files with built-in `wpr.exe` and open them on any machine with WPA installed.
- **Missing function names in WPA call stacks**: Build `Debug` or `RelWithDebInfo` (which produces `.pdb` files), add the build output folder to WPA's Symbol Path, and select **Trace -> Load Symbols**.
- **Stale `node_*_state.txt` files**: `run-cluster.ps1` cleans up `node_*_state.txt` automatically; if invoking `raft_benchmark.exe` manually after an aborted run, delete `node_*_state.txt` first.
