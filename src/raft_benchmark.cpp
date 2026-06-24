#include <iostream>
#include <vector>
#include <chrono>
#include <thread>
#include <memory>
#include <atomic>
#include <random>
#include <iomanip>
#include <cstdio> // For std::remove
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

// Measures leader election convergence time across 10 trials
double MeasureElectionConvergence(raft::NetworkRouter& router, const std::vector<raft::RaftNode*>& cluster) {
    std::cout << "\n[Benchmark] Measuring election convergence time (10 trials)..." << std::endl;
    double total_ms = 0;
    int successful_trials = 0;
    
    for (int trial = 1; trial <= 10; ++trial) {
        std::cout << "  Trial " << trial << "/10: ";
        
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
            total_ms += elapsed_ms;
            successful_trials++;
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
    
    return successful_trials > 0 ? (total_ms / successful_trials) : 0.0;
}

int main() {
    std::cout << "==================================================" << std::endl;
    std::cout << "      Raft Consensus Engine Performance Benchmark " << std::endl;
    std::cout << "==================================================" << std::endl;
    
    // Clean up any stale state files
    std::remove("node_1_state.txt");
    std::remove("node_2_state.txt");
    std::remove("node_3_state.txt");

    raft::NetworkRouter router;
    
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
        std::cerr << "[Error] No leader elected initially. Aborting." << std::endl;
        for (auto node : cluster) node->Stop();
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
    double avg_convergence_ms = MeasureElectionConvergence(router, cluster);
    
    // Stop cluster threads
    for (auto node : cluster) {
        node->Stop();
    }
    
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
    
    std::remove("node_1_state.txt");
    std::remove("node_2_state.txt");
    std::remove("node_3_state.txt");

    return 0;
}