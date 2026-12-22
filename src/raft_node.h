#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>
#include "circuit_breaker.h"
#include "command_dispatcher.h"
#include "common.h"

namespace raft {

class NetworkRouter;

struct RpcConfig {
    std::chrono::milliseconds rpc_timeout{60};
    int max_retries{2};
    std::chrono::milliseconds base_backoff{10};
    std::chrono::milliseconds max_backoff{40};
    size_t breaker_failure_threshold{3};
    std::chrono::milliseconds breaker_cooldown{250};
};

struct RpcStats {
    uint64_t attempts = 0;
    uint64_t retries = 0;
    uint64_t successes = 0;
    uint64_t timeouts_or_drops = 0;
    uint64_t breaker_rejected = 0;
};

class RaftNode {
public:
    friend class RequestVoteCommand;
    friend class AppendEntriesCommand;
    friend class HeartbeatCommand;
    RaftNode(int id, const std::vector<int>& peers, NetworkRouter* router);
    ~RaftNode();

    // Starts the background threads (Timers & outbound RPC pool)
    void Start();
    // Stops the background threads and drains outbound RPC pool
    void Stop();

    // Client write entry interface
    bool Propose(const std::string& command);

    // Client optimized read query interface (Read Index Optimization)
    std::optional<std::string> Read(const std::string& key);

    // RPC Handlers (Called by NetworkRouter)
    RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
    AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

    // Timeout-aware RPC Handlers (Called by NetworkRouter)
    std::optional<RequestVoteReply> HandleRequestVoteWithTimeout(
        const RequestVoteArgs& args,
        std::chrono::milliseconds timeout);
    std::optional<AppendEntriesReply> HandleAppendEntriesWithTimeout(
        const AppendEntriesArgs& args,
        std::chrono::milliseconds timeout);

    // Configuration & observability helpers for testing
    void SetRpcConfig(const RpcConfig& config);
    RpcConfig GetRpcConfig() const;
    RpcStats GetRpcStats() const;
    BreakerState GetPeerBreakerState(int peer_id) const;
    uint64_t GetPeerBreakerRejectedCount(int peer_id) const;
    uint64_t GetPeerBreakerTripCount(int peer_id) const;

    // Helpers to inspect state (Useful for assertions and testing)
    int GetId() const;
    NodeState GetState() const;
    int GetCurrentTerm() const;
    int GetVotedFor() const;

    // Day 2 Helpers:
    int GetLogSize() const;
    LogEntry GetLogEntry(int index) const;
    std::string GetStateValue(const std::string& key) const;

private:
    // Internal RPC processing (called by Command execute() methods)
    RequestVoteReply ProcessRequestVote(const RequestVoteArgs& args);
    AppendEntriesReply ProcessAppendEntries(const AppendEntriesArgs& args);

    // Outbound RPC retry + exponential backoff with jitter + circuit breaker helpers
    std::optional<RequestVoteReply> SendRequestVoteWithRetry(
        int peer,
        const RequestVoteArgs& args,
        const std::function<bool()>& should_continue);
    std::optional<AppendEntriesReply> SendAppendEntriesWithRetry(
        int peer,
        const AppendEntriesArgs& args,
        const std::function<bool()>& should_continue);

    std::chrono::milliseconds ComputeBackoffWithJitter(int attempt, const RpcConfig& cfg) const;
    bool SleepInterruptible(std::chrono::milliseconds duration);

    // State transitions (Must be called with mutex_ held)
    void TransitionToFollower(int term);
    void TransitionToCandidate();
    void TransitionToLeader();

    // Timer reset helper
    void ResetElectionTimeout();

    // Election & Heartbeat helpers
    void StartElection();
    void RunElectionTimer();

    void SendHeartbeats();
    void RunHeartbeatTimer();

    // Log Replication & State Machine Apply loops
    void ReplicateLogs();
    void RunApplyLoop();

    // Persistence Helpers (Must be called with mutex_ held)
    void Persist();
    void ReadPersist();

    // Node configuration
    int id_;
    std::vector<int> peers_;
    NetworkRouter* router_;

    // Threading & Synchronization
    mutable std::mutex mutex_;
    mutable std::mutex stop_mutex_;
    std::condition_variable stop_cv_;
    std::atomic<bool> running_;

    // Persistent state on all nodes (Raft Paper: Figure 2)
    int current_term_;
    int voted_for_;
    std::vector<LogEntry> log_;

    // Volatile state on all nodes
    int commit_index_;
    int last_applied_;

    // Volatile state on leaders (Reinitialized after election)
    std::unordered_map<int, int> next_index_;
    std::unordered_map<int, int> match_index_;

    // Local State Machine
    std::unordered_map<std::string, std::string> state_machine_;

    // Current role
    NodeState state_;
    std::atomic<NodeState> atomic_state_{NodeState::Follower};
    std::atomic<int> atomic_term_{0};

    // Timer variables
    std::chrono::steady_clock::time_point last_heartbeat_time_;
    std::chrono::milliseconds election_timeout_;
    bool election_active_ = false;
    std::chrono::steady_clock::time_point election_start_time_{};

    // Command Dispatchers (inbound RPC serializer + outbound RPC thread pool)
    std::unique_ptr<CommandDispatcher> dispatcher_;
    std::unique_ptr<CommandDispatcher> rpc_pool_;

    // Per-peer circuit breakers & RPC configuration
    mutable std::mutex config_mutex_;
    RpcConfig rpc_config_;
    std::unordered_map<int, std::unique_ptr<PeerCircuitBreaker>> peer_breakers_;
    std::atomic<uint64_t> rpc_attempts_{0};
    std::atomic<uint64_t> rpc_retries_{0};
    std::atomic<uint64_t> rpc_successes_{0};
    std::atomic<uint64_t> rpc_timeouts_or_drops_{0};
    std::atomic<uint64_t> rpc_breaker_rejected_{0};

    // Thread handles
    std::thread election_thread_;
    std::thread heartbeat_thread_;
    std::thread apply_thread_;
};

} // namespace raft
