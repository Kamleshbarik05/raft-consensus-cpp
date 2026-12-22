#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include "network_router.h"
#include "raft_node.h"

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <psapi.h>
#else
#include <sys/resource.h>
#include <unistd.h>
#endif

namespace {

struct ProcessMetrics {
    double cpu_user_ms = 0.0;
    double cpu_kernel_ms = 0.0;
    double working_set_mb = 0.0;
    double peak_working_set_mb = 0.0;
    uint64_t io_read_ops = 0;
    uint64_t io_write_ops = 0;
    uint64_t io_read_bytes = 0;
    uint64_t io_write_bytes = 0;
};

ProcessMetrics CaptureProcessMetrics() {
    ProcessMetrics m;
#ifdef _WIN32
    HANDLE proc = GetCurrentProcess();
    FILETIME create_ft{}, exit_ft{}, kernel_ft{}, user_ft{};
    if (GetProcessTimes(proc, &create_ft, &exit_ft, &kernel_ft, &user_ft)) {
        ULARGE_INTEGER k{}, u{};
        k.LowPart = kernel_ft.dwLowDateTime;
        k.HighPart = kernel_ft.dwHighDateTime;
        u.LowPart = user_ft.dwLowDateTime;
        u.HighPart = user_ft.dwHighDateTime;
        m.cpu_kernel_ms = static_cast<double>(k.QuadPart) / 10000.0;
        m.cpu_user_ms = static_cast<double>(u.QuadPart) / 10000.0;
    }
    PROCESS_MEMORY_COUNTERS pmc{};
    if (GetProcessMemoryInfo(proc, &pmc, sizeof(pmc))) {
        m.working_set_mb = static_cast<double>(pmc.WorkingSetSize) / (1024.0 * 1024.0);
        m.peak_working_set_mb = static_cast<double>(pmc.PeakWorkingSetSize) / (1024.0 * 1024.0);
    }
    IO_COUNTERS io{};
    if (GetProcessIoCounters(proc, &io)) {
        m.io_read_ops = io.ReadOperationCount;
        m.io_write_ops = io.WriteOperationCount;
        m.io_read_bytes = io.ReadTransferCount;
        m.io_write_bytes = io.WriteTransferCount;
    }
#else
    struct rusage ru{};
    if (getrusage(RUSAGE_SELF, &ru) == 0) {
        m.cpu_user_ms = ru.ru_utime.tv_sec * 1000.0 + ru.ru_utime.tv_usec / 1000.0;
        m.cpu_kernel_ms = ru.ru_stime.tv_sec * 1000.0 + ru.ru_stime.tv_usec / 1000.0;
        m.peak_working_set_mb = static_cast<double>(ru.ru_maxrss) / 1024.0;
    }
#endif
    return m;
}

void PrintResourceDelta(const char* label, const ProcessMetrics& before, const ProcessMetrics& after, double wall_sec) {
    const double cpu_ms = (after.cpu_user_ms - before.cpu_user_ms) + (after.cpu_kernel_ms - before.cpu_kernel_ms);
    const double cpu_pct = wall_sec > 0.0 ? (cpu_ms / (wall_sec * 1000.0)) * 100.0 : 0.0;
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  [" << label << " Process Metrics]"
              << " CPU=" << cpu_ms << " ms (" << cpu_pct << "% of 1 core)"
              << " | WorkingSet=" << after.working_set_mb << " MB (Peak " << after.peak_working_set_mb << " MB)"
              << " | DiskWriteOps=" << (after.io_write_ops - before.io_write_ops)
              << " | DiskWriteKB=" << (static_cast<double>(after.io_write_bytes - before.io_write_bytes) / 1024.0)
              << std::endl;
}

struct LatencyStats {
    size_t count = 0;
    double mean = 0.0;
    double min = 0.0;
    double p50 = 0.0;
    double p95 = 0.0;
    double p99 = 0.0;
    double max = 0.0;
};

double ComputePercentile(const std::vector<double>& sorted_vals, double p) {
    if (sorted_vals.empty()) {
        return 0.0;
    }
    const size_t n = sorted_vals.size();
    size_t rank = static_cast<size_t>(std::ceil((p / 100.0) * static_cast<double>(n)));
    if (rank == 0) {
        rank = 1;
    }
    return sorted_vals[std::min(n - 1, rank - 1)];
}

LatencyStats ComputeStats(std::vector<double> samples) {
    LatencyStats s;
    if (samples.empty()) {
        return s;
    }
    std::sort(samples.begin(), samples.end());
    s.count = samples.size();
    s.mean = std::accumulate(samples.begin(), samples.end(), 0.0) / static_cast<double>(s.count);
    s.min = samples.front();
    s.p50 = ComputePercentile(samples, 50.0);
    s.p95 = ComputePercentile(samples, 95.0);
    s.p99 = ComputePercentile(samples, 99.0);
    s.max = samples.back();
    return s;
}

void CleanupNodeFiles(int num_nodes) {
    for (int id = 1; id <= num_nodes; ++id) {
        std::string filename = "node_" + std::to_string(id) + "_state.txt";
        std::remove(filename.c_str());
    }
}

struct ClusterHarness {
    raft::NetworkRouter router;
    std::vector<std::unique_ptr<raft::RaftNode>> owned_nodes;
    std::vector<raft::RaftNode*> nodes;

    explicit ClusterHarness(int num_nodes) {
        CleanupNodeFiles(num_nodes);
        for (int id = 1; id <= num_nodes; ++id) {
            std::vector<int> peers;
            for (int other = 1; other <= num_nodes; ++other) {
                if (other != id) {
                    peers.push_back(other);
                }
            }
            owned_nodes.push_back(std::make_unique<raft::RaftNode>(id, peers, &router));
            nodes.push_back(owned_nodes.back().get());
            router.RegisterNode(id, owned_nodes.back().get());
        }
    }

    ~ClusterHarness() {
        StopAll();
        CleanupNodeFiles(static_cast<int>(nodes.size()));
    }

    void StartAll() {
        for (auto* n : nodes) {
            n->Start();
        }
    }

    void StopAll() {
        for (auto* n : nodes) {
            n->Stop();
        }
    }
};

} // namespace

// Helper to find the current leader in the cluster
raft::RaftNode* FindLeader(const std::vector<raft::RaftNode*>& nodes) {
    for (auto node : nodes) {
        if (node->GetState() == raft::NodeState::Leader) {
            return node;
        }
    }
    return nullptr;
}

// Simulates a Naive Full-Consensus Read (Log Replicated Read)
bool NaiveFullConsensusRead(raft::RaftNode* leader, const std::string& key, std::string& val) {
    if (!leader || leader->GetState() != raft::NodeState::Leader) {
        return false;
    }

    int next_log_idx = leader->GetLogSize();
    std::string dummy_cmd = "SET read_sync_dummy " + std::to_string(next_log_idx);

    if (!leader->Propose(dummy_cmd)) {
        return false;
    }

    while (leader->GetStateValue("read_sync_dummy") != std::to_string(next_log_idx)) {
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }

    val = leader->GetStateValue(key);
    return true;
}

// Measures leader election convergence time across N trials
double MeasureElectionConvergence(raft::NetworkRouter& router, const std::vector<raft::RaftNode*>& cluster, int trials = 10, LatencyStats* out_stats = nullptr) {
    std::cout << "\n[Benchmark] Measuring election convergence time (" << trials << " trials)..." << std::endl;
    std::vector<double> samples;
    samples.reserve(static_cast<size_t>(trials));

    for (int trial = 1; trial <= trials; ++trial) {
        std::cout << "  Trial " << trial << "/" << trials << ": ";

        // Wait for cluster to stabilize
        std::this_thread::sleep_for(std::chrono::seconds(1));

        raft::RaftNode* leader = FindLeader(cluster);
        if (!leader) {
            std::cout << "Skipped (no leader initially)" << std::endl;
            continue;
        }

        int leader_id = leader->GetId();

        // Crash the leader (both network partition and stopping the thread execution loops)
        auto start_crash = std::chrono::high_resolution_clock::now();
        router.CrashNode(leader_id);
        leader->Stop();

        // Poll the remaining nodes to check when a new leader is elected
        raft::RaftNode* new_leader = nullptr;
        auto timeout = std::chrono::seconds(5);
        auto polling_start = std::chrono::high_resolution_clock::now();

        while (std::chrono::high_resolution_clock::now() - polling_start < timeout) {
            for (auto node : cluster) {
                if (node->GetId() != leader_id && node->GetState() == raft::NodeState::Leader) {
                    new_leader = node;
                    break;
                }
            }
            if (new_leader) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        auto end_recovery = std::chrono::high_resolution_clock::now();

        if (new_leader) {
            double elapsed_ms = std::chrono::duration<double, std::ratio<1, 1000>>(end_recovery - start_crash).count();
            std::cout << "New leader elected (Node " << new_leader->GetId() << ") in " << elapsed_ms << " ms" << std::endl;
            samples.push_back(elapsed_ms);
        } else {
            std::cout << "Timeout (no leader elected in 5s)" << std::endl;
        }

        // Clean up node state files to avoid recovery interference
        std::string filename = "node_" + std::to_string(leader_id) + "_state.txt";
        std::remove(filename.c_str());

        // Recover and restart the old leader node
        router.RecoverNode(leader_id);
        leader->Start();
    }

    LatencyStats stats = ComputeStats(std::move(samples));
    if (out_stats) {
        *out_stats = stats;
    }
    return stats.mean;
}

int RunDefaultBenchmark() {
    std::cout << "==================================================" << std::endl;
    std::cout << "      Raft Consensus Engine Performance Benchmark " << std::endl;
    std::cout << "==================================================" << std::endl;

    ClusterHarness harness(3);
    std::cout << "[Benchmark] Starting 3-node cluster..." << std::endl;
    harness.StartAll();

    std::this_thread::sleep_for(std::chrono::seconds(2));

    raft::RaftNode* leader = FindLeader(harness.nodes);
    if (!leader) {
        std::cerr << "[Error] No leader elected initially. Aborting." << std::endl;
        return 1;
    }
    std::cout << "[Benchmark] Leader elected: Node " << leader->GetId() << std::endl;

    // Seed key for reads
    leader->Propose("SET benchmark_key 42");
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // 1. Write Throughput
    std::cout << "\n[Benchmark 1/3] Measuring Write (Propose) Throughput..." << std::endl;
    auto start_write = std::chrono::high_resolution_clock::now();
    int write_count = 0;
    auto write_duration = std::chrono::seconds(5);
    while (std::chrono::high_resolution_clock::now() - start_write < write_duration) {
        std::string cmd = "SET key_" + std::to_string(write_count) + " val_" + std::to_string(write_count);
        if (leader->Propose(cmd)) {
            write_count++;
        }
    }
    double write_elapsed = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - start_write).count();
    double writes_per_sec = write_count / write_elapsed;

    // 2. ReadIndex Throughput
    std::cout << "\n[Benchmark 2/3] Measuring Read Index (Optimized) Read Throughput..." << std::endl;
    auto start_read_opt = std::chrono::high_resolution_clock::now();
    int read_opt_count = 0;
    auto read_opt_duration = std::chrono::seconds(5);
    while (std::chrono::high_resolution_clock::now() - start_read_opt < read_opt_duration) {
        auto res = leader->Read("benchmark_key");
        if (res.has_value() && *res == "42") {
            read_opt_count++;
        }
    }
    double read_opt_elapsed = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - start_read_opt).count();
    double reads_opt_per_sec = read_opt_count / read_opt_elapsed;

    // 3. Naive Reads (replicated via logs)
    std::cout << "\n[Benchmark 3/3] Measuring Naive Full-Consensus Read Throughput..." << std::endl;
    auto start_read_naive = std::chrono::high_resolution_clock::now();
    int read_naive_count = 0;
    auto read_naive_duration = std::chrono::seconds(5);
    while (std::chrono::high_resolution_clock::now() - start_read_naive < read_naive_duration) {
        std::string val;
        if (NaiveFullConsensusRead(leader, "benchmark_key", val) && val == "42") {
            read_naive_count++;
        }
    }
    double read_naive_elapsed = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - start_read_naive).count();
    double reads_naive_per_sec = read_naive_count / read_naive_elapsed;

    double speedup = reads_opt_per_sec / (reads_naive_per_sec > 0 ? reads_naive_per_sec : 1.0);

    // 4. Election Convergence Time
    double avg_convergence_ms = MeasureElectionConvergence(harness.router, harness.nodes, 10);

    harness.StopAll();

    // Print ASCII Results Table
    std::cout << "\n\n";
    std::cout << "========================================================================\n";
    std::cout << "                         RAFT ENGINE BENCHMARK RESULTS                  \n";
    std::cout << "========================================================================\n";
    std::cout << "  Metric                          | Value                              \n";
    std::cout << "----------------------------------+-------------------------------------\n";
    std::cout << "  Write (Propose) Throughput      | " << std::fixed << std::setprecision(2) << writes_per_sec << " ops/sec\n";
    std::cout << "  ReadIndex (Optimized) Read Thpt | " << std::fixed << std::setprecision(2) << reads_opt_per_sec << " ops/sec\n";
    std::cout << "  Naive Full-Consensus Read Thpt  | " << std::fixed << std::setprecision(2) << reads_naive_per_sec << " ops/sec\n";
    std::cout << "  ReadIndex Optimization Speedup  | " << std::fixed << std::setprecision(2) << speedup << "x\n";
    std::cout << "  Leader Election Convergence     | " << std::fixed << std::setprecision(2) << avg_convergence_ms << " ms (avg of 10 trials)\n";
    std::cout << "========================================================================\n";

    return 0;
}

int RunReplicationWorkload(int num_nodes, int duration_sec) {
    std::cout << "\n[Workload] " << num_nodes << "-Node Log Replication (" << duration_sec << "s)..." << std::endl;
    ClusterHarness harness(num_nodes);
    harness.StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(2));

    raft::RaftNode* leader = FindLeader(harness.nodes);
    if (!leader) {
        std::cerr << "[Error] No leader elected in " << num_nodes << "-node cluster." << std::endl;
        return 1;
    }

    std::vector<double> propose_lat_ms;
    std::vector<double> commit_lat_ms;
    propose_lat_ms.reserve(10000);
    commit_lat_ms.reserve(10000);

    ProcessMetrics pm_before = CaptureProcessMetrics();
    auto t_start = std::chrono::high_resolution_clock::now();
    int seq = 0;
    while (std::chrono::high_resolution_clock::now() - t_start < std::chrono::seconds(duration_sec)) {
        std::string key = "wl_k_" + std::to_string(seq);
        std::string val = "v_" + std::to_string(seq);
        auto op0 = std::chrono::high_resolution_clock::now();
        if (leader->Propose("SET " + key + " " + val)) {
            auto op1 = std::chrono::high_resolution_clock::now();
            propose_lat_ms.push_back(std::chrono::duration<double, std::milli>(op1 - op0).count());

            // Wait until quorum applies (at least leader applies) to measure replication/apply latency
            auto wait_deadline = std::chrono::high_resolution_clock::now() + std::chrono::seconds(2);
            while (leader->GetStateValue(key) != val && std::chrono::high_resolution_clock::now() < wait_deadline) {
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
            auto op2 = std::chrono::high_resolution_clock::now();
            commit_lat_ms.push_back(std::chrono::duration<double, std::milli>(op2 - op0).count());
            seq++;
        } else {
            leader = FindLeader(harness.nodes);
            if (!leader) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
    }
    double wall_sec = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - t_start).count();
    ProcessMetrics pm_after = CaptureProcessMetrics();
    harness.StopAll();

    LatencyStats prop_s = ComputeStats(std::move(propose_lat_ms));
    LatencyStats comm_s = ComputeStats(std::move(commit_lat_ms));
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Committed Ops: " << seq << " | Throughput: " << (seq / wall_sec) << " ops/sec\n";
    std::cout << "  Propose Latency (ms): mean=" << prop_s.mean << " p50=" << prop_s.p50
              << " p95=" << prop_s.p95 << " p99=" << prop_s.p99 << " max=" << prop_s.max << "\n";
    std::cout << "  Replication+Apply Latency (ms): mean=" << comm_s.mean << " p50=" << comm_s.p50
              << " p95=" << comm_s.p95 << " p99=" << comm_s.p99 << " max=" << comm_s.max << "\n";
    PrintResourceDelta("Replication", pm_before, pm_after, wall_sec);
    return 0;
}

int RunHeartbeatWorkload(int num_nodes, int duration_sec) {
    std::cout << "\n[Workload] " << num_nodes << "-Node Repeated Heartbeat Generation (" << duration_sec << "s)..." << std::endl;
    ClusterHarness harness(num_nodes);
    harness.StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(2));

    raft::RaftNode* leader = FindLeader(harness.nodes);
    if (!leader) {
        std::cerr << "[Error] No leader elected for heartbeat workload." << std::endl;
        return 1;
    }

    ProcessMetrics pm_before = CaptureProcessMetrics();
    auto t0 = std::chrono::high_resolution_clock::now();
    std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
    double wall_sec = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - t0).count();
    ProcessMetrics pm_after = CaptureProcessMetrics();
    raft::RpcStats stats = leader->GetRpcStats();
    harness.StopAll();

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Leader RPC Attempts: " << stats.attempts << " | Successes: " << stats.successes
              << " | Retries: " << stats.retries << "\n";
    PrintResourceDelta("Heartbeat", pm_before, pm_after, wall_sec);
    return 0;
}

int RunConcurrentWorkload(int duration_sec) {
    std::cout << "\n[Workload] 3-Node Concurrent Client Requests (2 writers + 2 ReadIndex readers, " << duration_sec << "s)..." << std::endl;
    ClusterHarness harness(3);
    harness.StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(2));

    raft::RaftNode* leader = FindLeader(harness.nodes);
    if (!leader) {
        std::cerr << "[Error] No leader elected for concurrent workload." << std::endl;
        return 1;
    }
    leader->Propose("SET hot_key hot_val");
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    std::atomic<bool> stop{false};
    std::atomic<int> total_writes{0};
    std::atomic<int> total_reads{0};
    std::vector<double> writer_lat_0, writer_lat_1, reader_lat_0, reader_lat_1;

    ProcessMetrics pm_before = CaptureProcessMetrics();
    auto t0 = std::chrono::high_resolution_clock::now();

    auto run_writer = [&](int wid, std::vector<double>& lats) {
        int i = 0;
        while (!stop.load()) {
            auto op0 = std::chrono::high_resolution_clock::now();
            if (leader->Propose("SET cw_" + std::to_string(wid) + "_" + std::to_string(i++) + " val")) {
                auto op1 = std::chrono::high_resolution_clock::now();
                lats.push_back(std::chrono::duration<double, std::milli>(op1 - op0).count());
                total_writes.fetch_add(1);
            }
        }
    };

    auto run_reader = [&](std::vector<double>& lats) {
        while (!stop.load()) {
            auto op0 = std::chrono::high_resolution_clock::now();
            auto res = leader->Read("hot_key");
            auto op1 = std::chrono::high_resolution_clock::now();
            if (res.has_value() && *res == "hot_val") {
                lats.push_back(std::chrono::duration<double, std::micro>(op1 - op0).count());
                total_reads.fetch_add(1);
            }
        }
    };

    std::thread w0(run_writer, 0, std::ref(writer_lat_0));
    std::thread w1(run_writer, 1, std::ref(writer_lat_1));
    std::thread r0(run_reader, std::ref(reader_lat_0));
    std::thread r1(run_reader, std::ref(reader_lat_1));

    std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
    stop.store(true);
    w0.join();
    w1.join();
    r0.join();
    r1.join();

    double wall_sec = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - t0).count();
    ProcessMetrics pm_after = CaptureProcessMetrics();
    harness.StopAll();

    writer_lat_0.insert(writer_lat_0.end(), writer_lat_1.begin(), writer_lat_1.end());
    reader_lat_0.insert(reader_lat_0.end(), reader_lat_1.begin(), reader_lat_1.end());
    LatencyStats ws = ComputeStats(std::move(writer_lat_0));
    LatencyStats rs = ComputeStats(std::move(reader_lat_0));

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Write Thpt: " << (total_writes.load() / wall_sec) << " ops/sec (n=" << ws.count << ")"
              << " | p50=" << ws.p50 << " ms p95=" << ws.p95 << " ms p99=" << ws.p99 << " ms\n";
    std::cout << "  ReadIndex Thpt: " << (total_reads.load() / wall_sec) << " ops/sec (n=" << rs.count << ")"
              << " | p50=" << rs.p50 << " us p95=" << rs.p95 << " us p99=" << rs.p99 << " us\n";
    PrintResourceDelta("Concurrent", pm_before, pm_after, wall_sec);
    return 0;
}

int RunFollowerFailureWorkload() {
    std::cout << "\n[Workload] 3-Node Follower Failure and Recovery..." << std::endl;
    ClusterHarness harness(3);
    harness.StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(2));

    raft::RaftNode* leader = FindLeader(harness.nodes);
    if (!leader) {
        std::cerr << "[Error] No leader elected for follower failure workload." << std::endl;
        return 1;
    }

    raft::RaftNode* follower = nullptr;
    for (auto* n : harness.nodes) {
        if (n->GetId() != leader->GetId()) {
            follower = n;
            break;
        }
    }
    int follower_id = follower->GetId();
    std::cout << "  Crashing Follower Node " << follower_id << " while proposing 50 entries..." << std::endl;

    ProcessMetrics pm_before = CaptureProcessMetrics();
    auto t0 = std::chrono::high_resolution_clock::now();
    harness.router.CrashNode(follower_id);
    follower->Stop();

    for (int i = 0; i < 50; ++i) {
        leader->Propose("SET fail_k_" + std::to_string(i) + " val_" + std::to_string(i));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    std::cout << "  Recovering Follower Node " << follower_id << " and timing catch-up..." << std::endl;
    auto rec_start = std::chrono::high_resolution_clock::now();
    harness.router.RecoverNode(follower_id);
    follower->Start();

    auto deadline = std::chrono::high_resolution_clock::now() + std::chrono::seconds(5);
    while (follower->GetStateValue("fail_k_49") != "val_49" && std::chrono::high_resolution_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    auto rec_end = std::chrono::high_resolution_clock::now();
    double catchup_ms = std::chrono::duration<double, std::milli>(rec_end - rec_start).count();
    double wall_sec = std::chrono::duration<double>(rec_end - t0).count();
    ProcessMetrics pm_after = CaptureProcessMetrics();
    bool synced = (follower->GetStateValue("fail_k_49") == "val_49");
    harness.StopAll();

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Catch-up status: " << (synced ? "SYNCED" : "TIMEOUT")
              << " | Catch-up duration: " << catchup_ms << " ms\n";
    PrintResourceDelta("FollowerRecovery", pm_before, pm_after, wall_sec);
    return synced ? 0 : 1;
}

int RunElectionWorkload(int num_nodes, int trials) {
    ClusterHarness harness(num_nodes);
    harness.StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(2));
    LatencyStats stats;
    MeasureElectionConvergence(harness.router, harness.nodes, trials, &stats);
    harness.StopAll();
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Election Convergence (" << num_nodes << " nodes, n=" << stats.count << "):"
              << " mean=" << stats.mean << " ms"
              << " min=" << stats.min << " ms"
              << " p50=" << stats.p50 << " ms"
              << " p95=" << stats.p95 << " ms"
              << " p99=" << stats.p99 << " ms"
              << " max=" << stats.max << " ms\n";
    return 0;
}

int main(int argc, char* argv[]) {
    std::string workload;
    int duration_sec = 5;
    int trials = 10;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--workload" && i + 1 < argc) {
            workload = argv[++i];
        } else if (arg == "--duration" && i + 1 < argc) {
            duration_sec = std::max(1, std::atoi(argv[++i]));
        } else if (arg == "--trials" && i + 1 < argc) {
            trials = std::max(1, std::atoi(argv[++i]));
        } else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: raft_benchmark [--workload <all|cluster3|cluster5|election|heartbeat|replication|concurrent|failover>] [--duration <sec>] [--trials <n>]\n";
            return 0;
        }
    }

    if (workload.empty()) {
        return RunDefaultBenchmark();
    }

    int rc = 0;
    if (workload == "cluster3" || workload == "replication") {
        rc |= RunReplicationWorkload(3, duration_sec);
    } else if (workload == "cluster5") {
        rc |= RunReplicationWorkload(5, duration_sec);
    } else if (workload == "election") {
        rc |= RunElectionWorkload(3, trials);
    } else if (workload == "heartbeat") {
        rc |= RunHeartbeatWorkload(3, duration_sec);
    } else if (workload == "concurrent") {
        rc |= RunConcurrentWorkload(duration_sec);
    } else if (workload == "failover") {
        rc |= RunFollowerFailureWorkload();
    } else if (workload == "all") {
        rc |= RunElectionWorkload(3, trials);
        rc |= RunHeartbeatWorkload(3, duration_sec);
        rc |= RunReplicationWorkload(3, duration_sec);
        rc |= RunReplicationWorkload(5, duration_sec);
        rc |= RunConcurrentWorkload(duration_sec);
        rc |= RunFollowerFailureWorkload();
        std::cout << "\n[Note] Snapshot generation workload skipped: log compaction / InstallSnapshot is not implemented in this engine.\n";
    } else {
        std::cerr << "Unknown workload: " << workload << "\n";
        return 1;
    }

    return rc;
}
