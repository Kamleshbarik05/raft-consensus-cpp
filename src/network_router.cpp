#include "network_router.h"
#include "raft_node.h" // Will contain HandleRequestVote/HandleAppendEntries declarations

namespace raft {

void NetworkRouter::RegisterNode(int id, RaftNode* node) {
    std::lock_guard<std::mutex> lock(mutex_);
    nodes_[id] = node;
}

void NetworkRouter::CrashNode(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    crashed_nodes_.insert(id);
}

void NetworkRouter::RecoverNode(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    crashed_nodes_.erase(id);
}

bool NetworkRouter::IsCrashed(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    return crashed_nodes_.count(id) > 0;
}

void NetworkRouter::SetPartition(const std::vector<std::vector<int>>& groups) {
    std::lock_guard<std::mutex> lock(mutex_);
    partition_map_.clear();
    for (size_t g = 0; g < groups.size(); ++g) {
        for (int nodeId : groups[g]) {
            partition_map_[nodeId] = static_cast<int>(g);
        }
    }
}

void NetworkRouter::HealPartition() {
    std::lock_guard<std::mutex> lock(mutex_);
    partition_map_.clear();
}

bool NetworkRouter::CanCommunicate(int senderId, int receiverId) {
    // Both nodes must not be crashed
    if (crashed_nodes_.count(senderId) > 0 || crashed_nodes_.count(receiverId) > 0) {
        return false;
    }
    
    // If partitions exist, both nodes must belong to the same partition group
    if (!partition_map_.empty()) {
        auto s_it = partition_map_.find(senderId);
        auto r_it = partition_map_.find(receiverId);
        // If either node is not in the partition map, they are disconnected
        if (s_it == partition_map_.end() || r_it == partition_map_.end()) {
            return false;
        }
        return s_it->second == r_it->second;
    }
    
    return true;
}

std::optional<RequestVoteReply> NetworkRouter::SendRequestVote(int senderId, int receiverId, const RequestVoteArgs& args) {
    RaftNode* target = nullptr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!CanCommunicate(senderId, receiverId)) {
            return std::nullopt; // Simulates network failure or node crashed
        }
        auto it = nodes_.find(receiverId);
        if (it != nodes_.end()) {
            target = it->second;
        }
    }
    
    if (target) {
        // Dispatch directly to target node's RPC handler
        return target->HandleRequestVote(args);
    }
    return std::nullopt;
}

std::optional<AppendEntriesReply> NetworkRouter::SendAppendEntries(int senderId, int receiverId, const AppendEntriesArgs& args) {
    RaftNode* target = nullptr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!CanCommunicate(senderId, receiverId)) {
            return std::nullopt; // Simulates network failure or node crashed
        }
        auto it = nodes_.find(receiverId);
        if (it != nodes_.end()) {
            target = it->second;
        }
    }
    
    if (target) {
        // Dispatch directly to target node's RPC handler
        return target->HandleAppendEntries(args);
    }
    return std::nullopt;
}

} // namespace raft
