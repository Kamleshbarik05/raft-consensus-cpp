#pragma once

#include <vector>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <chrono>
#include <thread>
#include <condition_variable>
#include <atomic>
#include <optional>
#include "common.h"
#include "command_dispatcher.h"


namespace raft {

class NetworkRouter;

class RaftNode {
public:
    friend class RequestVoteCommand;
    friend class AppendEntriesCommand;
    friend class HeartbeatCommand;
    RaftNode(int id, const std::vector<int>& peers, NetworkRouter* router);
    ~RaftNode();

    // Starts the background threads (Timers)
    void Start();
    // Stops the background threads
    void Stop();

    // Client write entry interface
    bool Propose(const std::string& command);
    
    // Client optimized read query interface (Read Index Optimization)
    std::optional<std::string> Read(const std::string& key);

    // RPC Handlers (Called by NetworkRouter)
    RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
    AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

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
    bool running_;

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

    // Timer variables
    std::chrono::steady_clock::time_point last_heartbeat_time_;
    std::chrono::milliseconds election_timeout_;
    // Command Dispatcher
    std::unique_ptr<CommandDispatcher> dispatcher_;

    // Thread handles
    std::thread election_thread_;
    std::thread heartbeat_thread_;
    std::thread apply_thread_;
};

} // namespace raft