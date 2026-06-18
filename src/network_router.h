#pragma once

#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <optional>
#include <mutex>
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

    // Sends a RequestVote RPC. Returns std::nullopt if the packet was lost or timed out.
    std::optional<RequestVoteReply> SendRequestVote(int senderId, int receiverId, const RequestVoteArgs& args);

    // Sends an AppendEntries RPC. Returns std::nullopt if the packet was lost or timed out.
    std::optional<AppendEntriesReply> SendAppendEntries(int senderId, int receiverId, const AppendEntriesArgs& args);

private:
    // Helper to check if a message can flow between two nodes
    bool CanCommunicate(int senderId, int receiverId);

    std::mutex mutex_;
    std::unordered_map<int, RaftNode*> nodes_;
    std::unordered_set<int> crashed_nodes_;
    
    // Group ID mapping: node_id -> group_id
    // If two nodes have different group IDs, they cannot communicate.
    std::unordered_map<int, int> partition_map_;
};

} // namespace raft
