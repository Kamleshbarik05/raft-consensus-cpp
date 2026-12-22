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

    RaftNode* NodeById(int id) {
        if (id == 1) return n1.get();
        if (id == 2) return n2.get();
        return n3.get();
    }

    RaftNode* WaitForLeader(std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (RaftNode* leader = FindLeader()) {
                return leader;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        return FindLeader();
    }

    RaftNode* WaitForMajorityLeader(const std::vector<int>& majority,
                                    std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            for (int id : majority) {
                RaftNode* node = NodeById(id);
                if (node->GetState() == NodeState::Leader) {
                    return node;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        return nullptr;
    }

    bool ProposeWithLeaderRetry(const std::string& command,
                                std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            RaftNode* leader = FindLeader();
            if (leader && leader->Propose(command)) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
        }
        return false;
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

// 7. Retries with exponential backoff + jitter succeed under 40% packet loss
TEST_F(RaftTest, RpcTimeoutAndRetryUnderPacketLoss) {
    RpcConfig cfg;
    cfg.rpc_timeout = std::chrono::milliseconds(50);
    cfg.max_retries = 3;
    cfg.base_backoff = std::chrono::milliseconds(5);
    cfg.max_backoff = std::chrono::milliseconds(20);
    cfg.breaker_failure_threshold = 5;
    cfg.breaker_cooldown = std::chrono::milliseconds(200);
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        node->SetRpcConfig(cfg);
    }

    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));

    RaftNode* leader = WaitForLeader();
    ASSERT_NE(leader, nullptr) << "Failed to elect initial leader";

    router.ResetStats();
    router.SetPacketLoss(0.40);

    for (int i = 0; i < 5; ++i) {
        EXPECT_TRUE(ProposeWithLeaderRetry("SET pkt_" + std::to_string(i) + " val_" + std::to_string(i)));
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
    }

    // Give retries time to deliver under packet loss, then clear chaos for final verification
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    router.SetPacketLoss(0.0);
    std::this_thread::sleep_for(std::chrono::milliseconds(800));

    EXPECT_GT(router.GetDroppedCount(), 0u) << "Chaos simulator did not drop any packets";
    uint64_t total_retries = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        total_retries += node->GetRpcStats().retries;
    }
    EXPECT_GT(total_retries, 0u) << "Cluster did not perform any RPC retries";

    int leader_count = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetState() == NodeState::Leader) {
            leader_count++;
        }
        for (int i = 0; i < 5; ++i) {
            EXPECT_EQ(node->GetStateValue("pkt_" + std::to_string(i)), "val_" + std::to_string(i))
                << "Node " << node->GetId() << " missing pkt_" << i;
        }
    }
    EXPECT_LE(leader_count, 1) << "Split-brain detected under packet loss";
}

// 8. Per-RPC timeouts fire on latency spikes > rpc_timeout, and retries recover when spikes are intermittent
TEST_F(RaftTest, RpcTimeoutOnLatencySpikeAndRecovery) {
    RpcConfig cfg;
    cfg.rpc_timeout = std::chrono::milliseconds(50);
    cfg.max_retries = 3;
    cfg.base_backoff = std::chrono::milliseconds(5);
    cfg.max_backoff = std::chrono::milliseconds(15);
    cfg.breaker_failure_threshold = 5;
    cfg.breaker_cooldown = std::chrono::milliseconds(200);
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        node->SetRpcConfig(cfg);
    }

    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));

    RaftNode* leader = WaitForLeader();
    ASSERT_NE(leader, nullptr);
    EXPECT_TRUE(ProposeWithLeaderRetry("SET spike_base 100"));
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    router.ResetStats();
    // 100% latency spike of 120ms exceeds the 50ms per-RPC timeout with headroom for CI jitter
    router.SetLatencySpike(1.0, std::chrono::milliseconds(120));

    auto timed_out_read = leader->Read("spike_base");
    EXPECT_FALSE(timed_out_read.has_value()) << "Read should fail when all peer RPCs exceed per-RPC timeout";
    EXPECT_GT(router.GetTimedOutCount(), 0u) << "Expected per-RPC timeouts under 120ms latency spike";
    uint64_t total_timeouts = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        total_timeouts += node->GetRpcStats().timeouts_or_drops;
    }
    EXPECT_GT(total_timeouts, 0u);

    // Reduce spike probability to 35% so retries succeed within backoff window
    router.SetLatencySpike(0.35, std::chrono::milliseconds(120));
    std::this_thread::sleep_for(std::chrono::seconds(1));

    ASSERT_NE(WaitForLeader(), nullptr) << "Cluster should maintain or elect a leader under 35% latency spikes";
    EXPECT_TRUE(ProposeWithLeaderRetry("SET spike_recovered 456"));
    std::this_thread::sleep_for(std::chrono::milliseconds(800));
    router.ClearChaos();
    std::this_thread::sleep_for(std::chrono::milliseconds(800));

    uint64_t total_retries = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        total_retries += node->GetRpcStats().retries;
    }
    EXPECT_GT(total_retries, 0u) << "Expected retries to recover from intermittent latency spikes";

    int leader_count = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetState() == NodeState::Leader) {
            leader_count++;
        }
        EXPECT_EQ(node->GetStateValue("spike_base"), "100");
        EXPECT_EQ(node->GetStateValue("spike_recovered"), "456");
    }
    EXPECT_LE(leader_count, 1);
}

// 9. Circuit-breaker trips on repeated peer failures, suppresses hammering, and recovers after cooldown
TEST_F(RaftTest, CircuitBreakerTripsOnPartitionAndRecoversAfterCooldown) {
    RpcConfig cfg;
    cfg.rpc_timeout = std::chrono::milliseconds(50);
    cfg.max_retries = 1;
    cfg.base_backoff = std::chrono::milliseconds(5);
    cfg.max_backoff = std::chrono::milliseconds(10);
    cfg.breaker_failure_threshold = 3;
    cfg.breaker_cooldown = std::chrono::milliseconds(250);
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        node->SetRpcConfig(cfg);
    }

    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));

    RaftNode* initial_leader = WaitForLeader();
    ASSERT_NE(initial_leader, nullptr);
    int isolated_id = initial_leader->GetId();

    std::vector<int> majority;
    for (int id : {1, 2, 3}) {
        if (id != isolated_id) {
            majority.push_back(id);
        }
    }

    // Isolate initial_leader so all outbound RPCs to majority fail repeatedly
    router.SetPartition({{isolated_id}, majority});
    std::this_thread::sleep_for(std::chrono::milliseconds(700));

    // Verify circuit-breaker tripped and suppressed repeated hammering to at least one peer
    uint64_t total_trips = 0;
    uint64_t total_rejected = 0;
    for (int peer_id : majority) {
        total_trips += initial_leader->GetPeerBreakerTripCount(peer_id);
        total_rejected += initial_leader->GetPeerBreakerRejectedCount(peer_id);
    }
    EXPECT_GE(total_trips, 1u) << "Circuit breaker should have tripped during partition";
    EXPECT_GT(total_rejected, 0u) << "Circuit breaker should have suppressed hammering failing peers";

    // Wait for majority to elect a new leader and commit a write
    RaftNode* new_leader = WaitForMajorityLeader(majority);
    ASSERT_NE(new_leader, nullptr) << "Majority failed to elect a new leader";
    bool proposed = false;
    auto propose_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < propose_deadline) {
        new_leader = WaitForMajorityLeader(majority, std::chrono::milliseconds(200));
        if (new_leader && new_leader->Propose("SET cb_key cb_val")) {
            proposed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
    }
    EXPECT_TRUE(proposed);
    std::this_thread::sleep_for(std::chrono::milliseconds(400));

    // Heal partition and wait past breaker_cooldown (250ms) so HalfOpen probes succeed -> Closed.
    // Rejoining isolated_id may have bumped its term during partition and triggered a post-heal
    // re-election among majority nodes, so inspect the converged active leader rather than assuming
    // the pre-heal pointer retained leadership.
    router.HealPartition();
    RaftNode* post_heal_leader = nullptr;
    auto heal_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < heal_deadline) {
        post_heal_leader = FindLeader();
        bool all_applied = true;
        for (auto node : {n1.get(), n2.get(), n3.get()}) {
            if (node->GetStateValue("cb_key") != "cb_val") {
                all_applied = false;
                break;
            }
        }
        if (post_heal_leader && all_applied && initial_leader->GetState() == NodeState::Follower) {
            bool all_closed = true;
            for (int id : {1, 2, 3}) {
                if (id != post_heal_leader->GetId() &&
                    post_heal_leader->GetPeerBreakerState(id) != BreakerState::Closed) {
                    all_closed = false;
                    break;
                }
            }
            if (all_closed) {
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    ASSERT_NE(post_heal_leader, nullptr) << "Cluster failed to converge on a leader after partition heal";
    EXPECT_EQ(initial_leader->GetState(), NodeState::Follower);
    for (int id : {1, 2, 3}) {
        if (id != post_heal_leader->GetId()) {
            EXPECT_EQ(post_heal_leader->GetPeerBreakerState(id), BreakerState::Closed);
        }
    }

    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        EXPECT_EQ(node->GetStateValue("cb_key"), "cb_val");
    }
}

// 10. Combined chaos: packet loss + latency spikes + split-brain partition with zero data loss
TEST_F(RaftTest, CombinedChaosPacketLossLatencySpikesAndPartition) {
    RpcConfig cfg;
    cfg.rpc_timeout = std::chrono::milliseconds(50);
    cfg.max_retries = 2;
    cfg.base_backoff = std::chrono::milliseconds(5);
    cfg.max_backoff = std::chrono::milliseconds(15);
    cfg.breaker_failure_threshold = 4;
    cfg.breaker_cooldown = std::chrono::milliseconds(200);
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        node->SetRpcConfig(cfg);
    }

    StartAll();
    std::this_thread::sleep_for(std::chrono::seconds(1));

    RaftNode* initial_leader = WaitForLeader();
    ASSERT_NE(initial_leader, nullptr);
    int isolated_id = initial_leader->GetId();

    std::vector<int> majority;
    for (int id : {1, 2, 3}) {
        if (id != isolated_id) {
            majority.push_back(id);
        }
    }

    router.ResetStats();
    router.SetPacketLoss(0.25);
    router.SetLatencySpike(0.25, std::chrono::milliseconds(120));
    router.SetPartition({{isolated_id}, majority});

    std::this_thread::sleep_for(std::chrono::seconds(1));

    RaftNode* new_leader = WaitForMajorityLeader(majority);
    ASSERT_NE(new_leader, nullptr) << "Majority failed to elect leader under combined chaos";

    for (int i = 0; i < 4; ++i) {
        bool proposed = false;
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            new_leader = WaitForMajorityLeader(majority, std::chrono::milliseconds(200));
            if (new_leader && new_leader->Propose("SET combo_" + std::to_string(i) + " v_" + std::to_string(i))) {
                proposed = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
        }
        EXPECT_TRUE(proposed) << "Failed to propose combo_" << i;
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
    }

    // Heal partition while keeping chaos briefly, then clear chaos and allow final catch-up
    router.HealPartition();
    std::this_thread::sleep_for(std::chrono::seconds(1));
    router.ClearChaos();

    auto catchup_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < catchup_deadline) {
        bool all_caught_up = (FindLeader() != nullptr);
        if (all_caught_up) {
            for (auto node : {n1.get(), n2.get(), n3.get()}) {
                for (int i = 0; i < 4; ++i) {
                    if (node->GetStateValue("combo_" + std::to_string(i)) != "v_" + std::to_string(i)) {
                        all_caught_up = false;
                        break;
                    }
                }
                if (!all_caught_up) break;
            }
        }
        if (all_caught_up) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    EXPECT_GT(router.GetDroppedCount(), 0u);
    EXPECT_GT(router.GetTimedOutCount(), 0u);

    int leader_count = 0;
    for (auto node : {n1.get(), n2.get(), n3.get()}) {
        if (node->GetState() == NodeState::Leader) {
            leader_count++;
        }
        for (int i = 0; i < 4; ++i) {
            EXPECT_EQ(node->GetStateValue("combo_" + std::to_string(i)), "v_" + std::to_string(i))
                << "Node " << node->GetId() << " missing combo_" << i;
        }
    }
    EXPECT_LE(leader_count, 1) << "Split-brain detected after combined chaos";
}

} // namespace test
} // namespace raft