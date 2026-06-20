#include <iostream>
#include <vector>
#include <chrono>
#include <thread>
#include <memory>
#include <atomic>
#include <random>
#include "network_router.h"
#include "raft_node.h"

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
// It proposes a command and blocks until the leader replicates and commits it
bool NaiveFullConsensusRead(raft::RaftNode* leader, const std::string& key, std::string& val) {
    if (!leader || leader->GetState() != raft::NodeState::Leader) {
        return false;
    }
    
    // Propose a dummy command to force log replication and commitment round-trip
    // This is the naive way of doing reads (replicating every read as a log entry)
    int next_log_idx = leader->GetLogSize();
    std::string dummy_cmd = "SET read_sync_dummy " + std::to_string(next_log_idx);
    
    if (!leader->Propose(dummy_cmd)) {
        return false;
    }
    
    // Poll until the log entry is committed and applied to the state machine
    // In our implementation, since applying is async, we poll the value of dummy key
    while (leader->GetStateValue("read_sync_dummy") != std::to_string(next_log_idx)) {
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    
    val = leader->GetStateValue(key);
    return true;
}

int main() {
    std::cout << "==================================================" << std::endl;
    std::cout << "      Raft Consensus Engine Performance Benchmark " << std::endl;
    std::cout << "==================================================" << std::endl;
    
    raft::NetworkRouter router;
    
    // Create 3-node cluster
    std::vector<int> peers1 = {2, 3};
    std::vector<int> peers2 = {1, 3};
    std::vector<int> peers3 = {1, 2};
    
    auto n1 = std::make_unique<raft::RaftNode>(1, peers1, &router);
    auto n2 = std::make_unique<raft::RaftNode>(2, peers2, &router);
    auto n3 = std::make_unique<raft::RaftNode>(3, peers3, &router);
    
    router.RegisterNode(1, n1.get());
    router.RegisterNode(2, n2.get());
    router.RegisterNode(3, n3.get());
    
    std::vector<raft::RaftNode*> cluster = {n1.get(), n2.get(), n3.get()};
    
    std::cout << "[Benchmark] Starting 3-node cluster..." << std::endl;
    for (auto node : cluster) {
        node->Start();
    }
    
    // Wait for leader election
    std::this_thread::sleep_for(std::chrono::seconds(2));
    
    raft::RaftNode* leader = FindLeader(cluster);
    if (!leader) {
        std::cerr << "[Error] No leader elected in 2 seconds. Aborting benchmark." << std::endl;
        for (auto node : cluster) node->Stop();
        return 1;
    }
    std::cout << "[Benchmark] Leader elected: Node " << leader->GetId() << std::endl;
    
    // Seed database with initial value
    leader->Propose("SET benchmark_key 42");
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // -----------------------------------------------------------------
    // 1. Write Throughput Benchmark
    // -----------------------------------------------------------------
    std::cout << "\n[Benchmark 1/3] Measuring Write (Propose) Throughput..." << std::endl;
    auto start_write = std::chrono::high_resolution_clock::now();
    int write_count = 0;
    auto write_duration = std::chrono::seconds(2);
    
    while (std::chrono::high_resolution_clock::now() - start_write < write_duration) {
        std::string cmd = "SET key_" + std::to_string(write_count) + " val_" + std::to_string(write_count);
        if (leader->Propose(cmd)) {
            write_count++;
        }
    }
    auto end_write = std::chrono::high_resolution_clock::now();
    double write_elapsed = std::chrono::duration<double>(end_write - start_write).count();
    double writes_per_sec = write_count / write_elapsed;
    
    std::cout << "  Completed " << write_count << " proposals in " << write_elapsed << " seconds." << std::endl;
    std::cout << "  Write Throughput: " << writes_per_sec << " proposals/sec" << std::endl;
    
    // Wait for log replication to settle
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    // -----------------------------------------------------------------
    // 2. Read Index Throughput Benchmark
    // -----------------------------------------------------------------
    std::cout << "\n[Benchmark 2/3] Measuring Read Index (Optimized) Read Throughput..." << std::endl;
    auto start_read_opt = std::chrono::high_resolution_clock::now();
    int read_opt_count = 0;
    auto read_opt_duration = std::chrono::seconds(2);
    
    while (std::chrono::high_resolution_clock::now() - start_read_opt < read_opt_duration) {
        auto res = leader->Read("benchmark_key");
        if (res.has_value() && *res == "42") {
            read_opt_count++;
        }
    }
    auto end_read_opt = std::chrono::high_resolution_clock::now();
    double read_opt_elapsed = std::chrono::duration<double>(end_read_opt - start_read_opt).count();
    double reads_opt_per_sec = read_opt_count / read_opt_elapsed;
    
    std::cout << "  Completed " << read_opt_count << " Read Index reads in " << read_opt_elapsed << " seconds." << std::endl;
    std::cout << "  Read Index Throughput: " << reads_opt_per_sec << " reads/sec" << std::endl;
    
    // -----------------------------------------------------------------
    // 3. Naive Full-Consensus Read Throughput Benchmark
    // -----------------------------------------------------------------
    std::cout << "\n[Benchmark 3/3] Measuring Naive Full-Consensus Read Throughput..." << std::endl;
    auto start_read_naive = std::chrono::high_resolution_clock::now();
    int read_naive_count = 0;
    auto read_naive_duration = std::chrono::seconds(2);
    
    while (std::chrono::high_resolution_clock::now() - start_read_naive < read_naive_duration) {
        std::string val;
        if (NaiveFullConsensusRead(leader, "benchmark_key", val) && val == "42") {
            read_naive_count++;
        }
    }
    auto end_read_naive = std::chrono::high_resolution_clock::now();
    double read_naive_elapsed = std::chrono::duration<double>(end_read_naive - start_read_naive).count();
    double reads_naive_per_sec = read_naive_count / read_naive_elapsed;
    
    std::cout << "  Completed " << read_naive_count << " naive reads in " << read_naive_elapsed << " seconds." << std::endl;
    std::cout << "  Naive Read Throughput: " << reads_naive_per_sec << " reads/sec" << std::endl;
    
    // Speedup ratio
    double speedup = reads_opt_per_sec / (reads_naive_per_sec > 0 ? reads_naive_per_sec : 1.0);
    std::cout << "\n[Benchmark Results] Read Index Optimization Speedup: " << speedup << "x" << std::endl;
    
    std::cout << "\n[Benchmark] Stopping all nodes..." << std::endl;
    for (auto node : cluster) {
        node->Stop();
    }
    
    return 0;
}
