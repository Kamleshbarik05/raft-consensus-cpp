#include "network_router.h"
#include "raft_node.h"
#include <algorithm>
#include <random>
#include <thread>

namespace raft {

namespace {
std::mt19937& ThreadLocalRng() {
    thread_local std::mt19937 gen(std::random_device{}());
    return gen;
}
} // namespace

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

void NetworkRouter::SetPacketLoss(double probability) {
    std::lock_guard<std::mutex> lock(mutex_);
    chaos_.packet_loss_prob = std::clamp(probability, 0.0, 1.0);
}

void NetworkRouter::SetLatencyRange(std::chrono::milliseconds min_delay, std::chrono::milliseconds max_delay) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (min_delay.count() < 0) {
        min_delay = std::chrono::milliseconds(0);
    }
    if (max_delay < min_delay) {
        max_delay = min_delay;
    }
    chaos_.min_delay = min_delay;
    chaos_.max_delay = max_delay;
}

void NetworkRouter::SetLatencySpike(double spike_probability, std::chrono::milliseconds spike_delay) {
    std::lock_guard<std::mutex> lock(mutex_);
    chaos_.spike_prob = std::clamp(spike_probability, 0.0, 1.0);
    chaos_.spike_delay = spike_delay.count() > 0 ? spike_delay : std::chrono::milliseconds(0);
}

void NetworkRouter::ClearChaos() {
    std::lock_guard<std::mutex> lock(mutex_);
    partition_map_.clear();
    crashed_nodes_.clear();
    chaos_ = ChaosConfig{};
}

void NetworkRouter::ResetStats() {
    sent_count_.store(0);
    dropped_count_.store(0);
    timed_out_count_.store(0);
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

std::optional<std::chrono::milliseconds> NetworkRouter::SimulateTransit(
    int senderId,
    int receiverId,
    const ChaosConfig& cfg,
    std::chrono::milliseconds timeout) {
    auto& rng = ThreadLocalRng();

    if (cfg.packet_loss_prob > 0.0) {
        std::uniform_real_distribution<double> drop_dist(0.0, 1.0);
        if (drop_dist(rng) < cfg.packet_loss_prob) {
            dropped_count_.fetch_add(1);
            return std::nullopt;
        }
    }

    std::chrono::milliseconds delay{0};
    if (cfg.max_delay.count() > 0) {
        if (cfg.max_delay == cfg.min_delay) {
            delay += cfg.min_delay;
        } else {
            std::uniform_int_distribution<long long> delay_dist(cfg.min_delay.count(), cfg.max_delay.count());
            delay += std::chrono::milliseconds(delay_dist(rng));
        }
    }

    if (cfg.spike_prob > 0.0 && cfg.spike_delay.count() > 0) {
        std::uniform_real_distribution<double> spike_dist(0.0, 1.0);
        if (spike_dist(rng) < cfg.spike_prob) {
            delay += cfg.spike_delay;
        }
    }

    if (delay.count() > 0) {
        if (timeout.count() > 0 && delay >= timeout) {
            std::this_thread::sleep_for(timeout);
            timed_out_count_.fetch_add(1);
            return std::nullopt;
        }
        std::this_thread::sleep_for(delay);

        // Re-check crash/partition status after transit delay
        std::lock_guard<std::mutex> lock(mutex_);
        if (!CanCommunicate(senderId, receiverId)) {
            dropped_count_.fetch_add(1);
            return std::nullopt;
        }
    }

    if (timeout.count() > 0) {
        auto remaining = timeout - delay;
        if (remaining.count() <= 0) {
            timed_out_count_.fetch_add(1);
            return std::nullopt;
        }
        return remaining;
    }
    return timeout;
}

std::optional<RequestVoteReply> NetworkRouter::SendRequestVote(
    int senderId,
    int receiverId,
    const RequestVoteArgs& args,
    std::chrono::milliseconds timeout) {
    RaftNode* target = nullptr;
    ChaosConfig cfg;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sent_count_.fetch_add(1);
        if (!CanCommunicate(senderId, receiverId)) {
            dropped_count_.fetch_add(1);
            return std::nullopt;
        }
        auto it = nodes_.find(receiverId);
        if (it != nodes_.end()) {
            target = it->second;
        }
        cfg = chaos_;
    }

    if (!target) {
        return std::nullopt;
    }

    auto remaining = SimulateTransit(senderId, receiverId, cfg, timeout);
    if (!remaining.has_value()) {
        return std::nullopt;
    }

    auto reply = target->HandleRequestVoteWithTimeout(args, *remaining);
    if (!reply.has_value()) {
        timed_out_count_.fetch_add(1);
    }
    return reply;
}

std::optional<AppendEntriesReply> NetworkRouter::SendAppendEntries(
    int senderId,
    int receiverId,
    const AppendEntriesArgs& args,
    std::chrono::milliseconds timeout) {
    RaftNode* target = nullptr;
    ChaosConfig cfg;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sent_count_.fetch_add(1);
        if (!CanCommunicate(senderId, receiverId)) {
            dropped_count_.fetch_add(1);
            return std::nullopt;
        }
        auto it = nodes_.find(receiverId);
        if (it != nodes_.end()) {
            target = it->second;
        }
        cfg = chaos_;
    }

    if (!target) {
        return std::nullopt;
    }

    auto remaining = SimulateTransit(senderId, receiverId, cfg, timeout);
    if (!remaining.has_value()) {
        return std::nullopt;
    }

    auto reply = target->HandleAppendEntriesWithTimeout(args, *remaining);
    if (!reply.has_value()) {
        timed_out_count_.fetch_add(1);
    }
    return reply;
}

} // namespace raft
