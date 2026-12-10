#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "common.h"

namespace raft {

// Forward declaration of RaftNode (defined in raft_node.h later)
class RaftNode;

class NetworkRouter {
public:
    NetworkRouter() = default;

    // Register a node pointer with the router
    void RegisterNode(int id, RaftNode* node);

    // Node crash simulation
    void CrashNode(int id);
    void RecoverNode(int id);
    bool IsCrashed(int id);

    // Partition simulation: Takes groups of nodes (e.g. {{1, 2}, {3, 4, 5}})
    // Nodes can only communicate with other nodes in their own group.
    void SetPartition(const std::vector<std::vector<int>>& groups);
    void HealPartition();

    // Packet loss and latency chaos simulation
    void SetPacketLoss(double probability);
    void SetLatencyRange(std::chrono::milliseconds min_delay, std::chrono::milliseconds max_delay);
    void SetLatencySpike(double spike_probability, std::chrono::milliseconds spike_delay);
    void ClearChaos();

    // Telemetry counters for chaos & retry verification
    uint64_t GetSentCount() const { return sent_count_.load(); }
    uint64_t GetDroppedCount() const { return dropped_count_.load(); }
    uint64_t GetTimedOutCount() const { return timed_out_count_.load(); }
    void ResetStats();

    // Sends a RequestVote RPC with a per-RPC timeout. Returns std::nullopt if dropped or timed out.
    std::optional<RequestVoteReply> SendRequestVote(
        int senderId,
        int receiverId,
        const RequestVoteArgs& args,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(100));

    // Sends an AppendEntries RPC with a per-RPC timeout. Returns std::nullopt if dropped or timed out.
    std::optional<AppendEntriesReply> SendAppendEntries(
        int senderId,
        int receiverId,
        const AppendEntriesArgs& args,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(100));

private:
    struct ChaosConfig {
        double packet_loss_prob = 0.0;
        std::chrono::milliseconds min_delay{0};
        std::chrono::milliseconds max_delay{0};
        double spike_prob = 0.0;
        std::chrono::milliseconds spike_delay{0};
    };

    // Helper to check if a message can flow between two nodes (caller must hold mutex_)
    bool CanCommunicate(int senderId, int receiverId);

    // Helper to simulate packet drop & latency outside mutex_; returns remaining timeout budget or nullopt if dropped/timed out
    std::optional<std::chrono::milliseconds> SimulateTransit(
        int senderId,
        int receiverId,
        const ChaosConfig& cfg,
        std::chrono::milliseconds timeout);

    std::mutex mutex_;
    std::unordered_map<int, RaftNode*> nodes_;
    std::unordered_set<int> crashed_nodes_;

    // Group ID mapping: node_id -> group_id
    // If two nodes have different group IDs, they cannot communicate.
    std::unordered_map<int, int> partition_map_;

    ChaosConfig chaos_;
    std::atomic<uint64_t> sent_count_{0};
    std::atomic<uint64_t> dropped_count_{0};
    std::atomic<uint64_t> timed_out_count_{0};
};

} // namespace raft
