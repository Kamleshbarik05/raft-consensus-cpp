#include <gtest/gtest.h>
#include <thread>
#include <chrono>
#include <vector>
#include <memory>
#include <cstdio>
#include "raft_node.h"
#include "network_router.h"

namespace raft {
namespace test {

class RaftTest : public ::testing::Test {
protected:
    void SetUp() override {
        CleanupStateFiles();
        
        std::vector<int> peers1 = {2, 3};
        std::vector<int> peers2 = {1, 3};
        std::vector<int> peers3 = {1, 2};
        
        n1 = std::make_unique<RaftNode>(1, peers1, &router);
        n2 = std::make_unique<RaftNode>(2, peers2, &router);
        n3 = std::make_unique<RaftNode>(3, peers3, &router);
        
        router.RegisterNode(1, n1.get());
        router.RegisterNode(2, n2.get());
        router.RegisterNode(3, n3.get());
    }

    void TearDown() override {
        if (n1) n1->Stop();
        if (n2) n2->Stop();
        if (n3) n3->Stop();
        CleanupStateFiles();
    }

    void CleanupStateFiles() {
        std::remove("node_1_state.txt");
        std::remove("node_2_state.txt");
        std::remove("node_3_state.txt");
    }

    void StartAll() {
        n1->Start();
        n2->Start();
        n3->Start();
    }

    RaftNode* FindLeader() {
        for (auto node : {n1.get(), n2.get(), n3.get()}) {
            if (node->GetState() == NodeState::Leader) {
                return node;
            }
        }
        return nullptr;
    }

    NetworkRouter router;
    std::unique_ptr<RaftNode> n1;
    std::unique_ptr<RaftNode> n2;
    std::unique_ptr<RaftNode> n3;
};

// 1. Leader election correctness (single leader per term)
TEST_F(RaftTest, LeaderElectionSafety) {
    StartAll();
    // Allow cluster time to elect a leader
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    int leader_count = 0;
    int term = -1;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetState() == NodeState::Leader) {
            leader_count++;
            term = node->GetCurrentTerm();
        }
    }
    
    EXPECT_LE(leader_count, 1) << "More than one leader elected!";
    if (leader_count == 1) {
        EXPECT_GT(term, 0) << "Leader term should be greater than 0";
    }
}

// 2. Log replication across all 3 nodes
TEST_F(RaftTest, LogReplicationSuccess) {
    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    RaftNode* leader = FindLeader();
    ASSERT_NE(leader, nullptr) << "Failed to elect a leader in time";
    
    bool proposed = leader->Propose("SET key_test value_test");
    EXPECT_TRUE(proposed);
    
    // Wait for the heartbeat/append entries to replicate and apply
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        EXPECT_EQ(node->GetStateValue("key_test"), "value_test")
            << "Node " << node->GetId() << " did not apply the proposed value";
    }
}

// 3. Term clock monotonicity (never decreases)
TEST_F(RaftTest, TermClockMonotonicity) {
    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    int t1_initial = n1->GetCurrentTerm();
    int t2_initial = n2->GetCurrentTerm();
    int t3_initial = n3->GetCurrentTerm();
    
    RaftNode* leader = FindLeader();
    ASSERT_NE(leader, nullptr) << "Failed to elect a leader";
    int leader_id = leader->GetId();
    
    // Partition the leader to trigger elections in the majority group
    std::vector<int> majority;
    for (int id : {1, 2, 3}) {
        if (id != leader_id) {
            majority.push_back(id);
        }
    }
    
    router.SetPartition({{leader_id}, majority});
    std::this_thread::sleep_for(std::chrono::seconds(2)); // wait for new election
    
    // Verify that terms did not decrease on any node
    EXPECT_GE(n1->GetCurrentTerm(), t1_initial);
    EXPECT_GE(n2->GetCurrentTerm(), t2_initial);
    EXPECT_GE(n3->GetCurrentTerm(), t3_initial);
}

// 4. ReadIndex returns linearizable results
TEST_F(RaftTest, ReadIndexSafety) {
    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    RaftNode* initial_leader = FindLeader();
    ASSERT_NE(initial_leader, nullptr) << "Failed to elect initial leader";
    
    int stale_leader_id = initial_leader->GetId();
    EXPECT_TRUE(initial_leader->Propose("SET key_s 100"));
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    
    // Dynamically partition the stale leader away from the majority
    std::vector<int> majority;
    for (int id : {1, 2, 3}) {
        if (id != stale_leader_id) {
            majority.push_back(id);
        }
    }
    
    router.SetPartition({{stale_leader_id}, majority});
    std::this_thread::sleep_for(std::chrono::seconds(2)); // wait for election
    
    RaftNode* new_leader = nullptr;
    for (int id : majority) {
        RaftNode* node = (id == 1) ? n1.get() : ((id == 2) ? n2.get() : n3.get());
        if (node->GetState() == NodeState::Leader) {
            new_leader = node;
            break;
        }
    }
    
    ASSERT_NE(new_leader, nullptr) << "Failed to elect new leader in majority partition";
    EXPECT_TRUE(new_leader->Propose("SET key_s 300"));
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    
    // Read from the stale leader should fail or timeout (returning std::nullopt)
    auto stale_read = initial_leader->Read("key_s");
    EXPECT_FALSE(stale_read.has_value()) << "Stale leader returned stale value!";
    
    // Read from the fresh leader should succeed and return "300"
    auto fresh_read = new_leader->Read("key_s");
    ASSERT_TRUE(fresh_read.has_value());
    EXPECT_EQ(*fresh_read, "300");
}

// 5. Chaos: correct recovery after split-brain partition
TEST_F(RaftTest, ChaosSplitBrainRecovery) {
    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    RaftNode* initial_leader = FindLeader();
    ASSERT_NE(initial_leader, nullptr);
    int leader_id = initial_leader->GetId();
    
    std::vector<int> majority;
    for (int id : {1, 2, 3}) {
        if (id != leader_id) majority.push_back(id);
    }
    
    // Isolate leader
    router.SetPartition({{leader_id}, majority});
    std::this_thread::sleep_for(std::chrono::seconds(2)); // wait for election in majority
    
    RaftNode* new_leader = nullptr;
    for (int id : majority) {
        RaftNode* node = (id == 1) ? n1.get() : ((id == 2) ? n2.get() : n3.get());
        if (node->GetState() == NodeState::Leader) {
            new_leader = node;
            break;
        }
    }
    ASSERT_NE(new_leader, nullptr);
    
    // Propose to new leader
    EXPECT_TRUE(new_leader->Propose("SET key_chaos partition_val"));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Heal the partition
    router.HealPartition();
    std::this_thread::sleep_for(std::chrono::seconds(2)); // let nodes sync and catch up
    
    // Stale leader must be demoted and catch up
    EXPECT_EQ(initial_leader->GetState(), NodeState::Follower);
    EXPECT_EQ(initial_leader->GetStateValue("key_chaos"), "partition_val");
}

// 6. Chaos: correct recovery after leader crash mid-write
TEST_F(RaftTest, ChaosLeaderCrashMidWrite) {
    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    RaftNode* initial_leader = FindLeader();
    ASSERT_NE(initial_leader, nullptr);
    int leader_id = initial_leader->GetId();
    
    // Propose a write and immediately crash the leader
    EXPECT_TRUE(initial_leader->Propose("SET key_crash 50"));
    
    // Crash in network + stop threads
    router.CrashNode(leader_id);
    initial_leader->Stop();
    
    std::this_thread::sleep_for(std::chrono::seconds(2)); // wait for new election
    
    RaftNode* new_leader = nullptr;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetId() != leader_id && node->GetState() == NodeState::Leader) {
            new_leader = node;
            break;
        }
    }
    
    ASSERT_NE(new_leader, nullptr) << "New leader not elected after crash";
    
    // Propose new write to the new leader
    EXPECT_TRUE(new_leader->Propose("SET key_crash 100"));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Restart/Recover the crashed leader
    router.RecoverNode(leader_id);
    initial_leader->Start();
    
    std::this_thread::sleep_for(std::chrono::seconds(2)); // let it catch up
    
    // The restarted leader must sync to the new state machine value
    EXPECT_EQ(initial_leader->GetStateValue("key_crash"), "100");
}

} // namespace test
} // namespace raft