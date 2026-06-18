#include <iostream>
#include <vector>
#include <chrono>
#include <thread>
#include <cassert>
#include <cstdio> // For std::remove
#include "network_router.h"
#include "raft_node.h"

// Color codes for console output
#define ANSI_COLOR_RESET   "\033[0m"
#define ANSI_COLOR_GREEN   "\033[32m"
#define ANSI_COLOR_RED     "\033[31m"
#define ANSI_COLOR_CYAN    "\033[36m"

void AssertTrue(bool condition, const std::string& message) {
    if (condition) {
        std::cout << ANSI_COLOR_GREEN << "  [PASS] " << message << ANSI_COLOR_RESET << std::endl;
    } else {
        std::cout << ANSI_COLOR_RED << "  [FAIL] " << message << ANSI_COLOR_RESET << std::endl;
        assert(false);
    }
}

void CleanupStateFiles() {
    std::remove("node_1_state.txt");
    std::remove("node_2_state.txt");
    std::remove("node_3_state.txt");
}

// -------------------------------------------------------------
// Test 1: Verify Election Safety (At most one leader per term)
// -------------------------------------------------------------
void TestElectionSafety() {
    std::cout << ANSI_COLOR_CYAN << "\n[TEST] Verifying Election Safety..." << ANSI_COLOR_RESET << std::endl;
    CleanupStateFiles();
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
    
    n1->Start(); n2->Start(); n3->Start();
    std::this_thread::sleep_for(std::chrono::seconds(1)); // let election run
    
    int leader_count = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetState() == raft::NodeState::Leader) {
            leader_count++;
        }
    }
    
    AssertTrue(leader_count <= 1, "At most one leader elected in Term 1");
    
    n1->Stop(); n2->Stop(); n3->Stop();
}

// -------------------------------------------------------------
// Test 2: Verify Log Matching Invariant
// -------------------------------------------------------------
void TestLogMatching() {
    std::cout << ANSI_COLOR_CYAN << "\n[TEST] Verifying Log Matching Invariant..." << ANSI_COLOR_RESET << std::endl;
    CleanupStateFiles();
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
    
    n1->Start(); n2->Start(); n3->Start();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    // Find Leader
    raft::RaftNode* leader = nullptr;
    std::vector<raft::RaftNode*> cluster = {n1.get(), n2.get(), n3.get()};
    for (auto node : cluster) {
        if (node->GetState() == raft::NodeState::Leader) leader = node;
    }
    
    if (leader) {
        leader->Propose("SET key_a val_a");
        leader->Propose("SET key_b val_b");
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    
    n1->Stop(); n2->Stop(); n3->Stop();
    
    // Assert Log Matching rule
    bool mismatch_found = false;
    for (size_t i = 0; i < cluster.size(); ++i) {
        for (size_t j = i + 1; j < cluster.size(); ++j) {
            auto nodeA = cluster[i];
            auto nodeB = cluster[j];
            
            int min_size = std::min(nodeA->GetLogSize(), nodeB->GetLogSize());
            for (int k = 1; k < min_size; ++k) {
                auto entryA = nodeA->GetLogEntry(k);
                auto entryB = nodeB->GetLogEntry(k);
                if (entryA.term == entryB.term) {
                    if (entryA.command != entryB.command) {
                        mismatch_found = true;
                    }
                }
            }
        }
    }
    AssertTrue(!mismatch_found, "Log entries matching in term are identical across cluster");
}

// -------------------------------------------------------------
// Test 3: Verify State Machine Consistency
// -------------------------------------------------------------
void TestStateMachineConsistency() {
    std::cout << ANSI_COLOR_CYAN << "\n[TEST] Verifying State Machine Consistency..." << ANSI_COLOR_RESET << std::endl;
    CleanupStateFiles();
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
    
    n1->Start(); n2->Start(); n3->Start();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    raft::RaftNode* leader = nullptr;
    std::vector<raft::RaftNode*> cluster = {n1.get(), n2.get(), n3.get()};
    for (auto node : cluster) {
        if (node->GetState() == raft::NodeState::Leader) leader = node;
    }
    
    if (leader) {
        leader->Propose("SET config_key config_value");
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        
        for (auto node : cluster) {
            std::string val = node->GetStateValue("config_key");
            AssertTrue(val == "config_value", "Node " + std::to_string(node->GetId()) + " State Machine matches Leader exactly");
        }
    }
    
    n1->Stop(); n2->Stop(); n3->Stop();
}

// -------------------------------------------------------------
// Test 4: Verify Read Index Safety (Stale Leader Protection)
// -------------------------------------------------------------
void TestReadIndexSafety() {
    std::cout << ANSI_COLOR_CYAN << "\n[TEST] Verifying Read Index Linearizable Safety..." << ANSI_COLOR_RESET << std::endl;
    CleanupStateFiles();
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
    
    n1->Start(); n2->Start(); n3->Start();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    // Find who became the initial leader
    raft::RaftNode* initial_leader = nullptr;
    std::vector<raft::RaftNode*> cluster = {n1.get(), n2.get(), n3.get()};
    for (auto node : cluster) {
        if (node->GetState() == raft::NodeState::Leader) {
            initial_leader = node;
            break;
        }
    }
    
    AssertTrue(initial_leader != nullptr, "An initial leader was elected");
    if (!initial_leader) {
        n1->Stop(); n2->Stop(); n3->Stop();
        return;
    }
    
    int stale_leader_id = initial_leader->GetId();
    std::cout << ">>> Initial leader is Node " << stale_leader_id << ". Proposing key_s=100..." << std::endl;
    initial_leader->Propose("SET key_s 100");
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    
    // Dynamically build majority group (excluding the stale leader)
    std::vector<int> majority_group;
    for (int id : {1, 2, 3}) {
        if (id != stale_leader_id) {
            majority_group.push_back(id);
        }
    }
    
    // Isolate stale leader Node
    std::cout << ">>> Partitioning Node " << stale_leader_id << " (stale leader) away..." << std::endl;
    router.SetPartition({{stale_leader_id}, majority_group});
    std::this_thread::sleep_for(std::chrono::seconds(2)); // wait for election
    
    // Find new leader in majority group
    raft::RaftNode* new_leader = nullptr;
    for (int id : majority_group) {
        raft::RaftNode* node = (id == 1) ? n1.get() : ((id == 2) ? n2.get() : n3.get());
        if (node->GetState() == raft::NodeState::Leader) {
            new_leader = node;
            break;
        }
    }
    
    AssertTrue(new_leader != nullptr, "A new leader was elected in the majority group");
    if (new_leader) {
        std::cout << ">>> New leader is Node " << new_leader->GetId() << ". Proposing key_s=300..." << std::endl;
        new_leader->Propose("SET key_s 300");
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    }
    
    // Read from stale leader (should fail/time out)
    std::cout << ">>> Querying Read(\"key_s\") from stale leader Node " << stale_leader_id << "..." << std::endl;
    auto stale_read = initial_leader->Read("key_s");
    AssertTrue(!stale_read.has_value(), "Stale leader (Node " + std::to_string(stale_leader_id) + ") rejected read request during partition");
    
    // Read from true leader (should succeed with fresh value "300")
    if (new_leader) {
        std::cout << ">>> Querying Read(\"key_s\") from true leader Node " << new_leader->GetId() << "..." << std::endl;
        auto fresh_read = new_leader->Read("key_s");
        AssertTrue(fresh_read.has_value() && *fresh_read == "300", 
                   "True leader (Node " + std::to_string(new_leader->GetId()) + ") returned fresh committed value (300)");
    }
    
    n1->Stop(); n2->Stop(); n3->Stop();
}

int main() {
    std::cout << ANSI_COLOR_CYAN << "===========================================" << std::endl;
    std::cout << "      Raft Invariant Validation Suite      " << std::endl;
    std::cout << "===========================================" << ANSI_COLOR_RESET << std::endl;
    
    TestElectionSafety();
    TestLogMatching();
    TestStateMachineConsistency();
    TestReadIndexSafety();
    
    std::cout << ANSI_COLOR_GREEN << "\n[SUCCESS] All Raft Safety Invariant Tests Passed Successfully!" << ANSI_COLOR_RESET << std::endl;
    
    // Cleanup files at the end of runs
    CleanupStateFiles();
    return 0;
}