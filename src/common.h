#pragma once

#include <string>
#include <vector>

namespace raft {

// Represents the role of a node in the cluster
enum class NodeState {
    Follower,
    Candidate,
    Leader
};

// A single log entry in the Raft state machine
struct LogEntry {
    int term;            // The term this entry was created by the leader
    std::string command; // The state machine command (e.g., "SET x 10")
};

// RequestVote RPC arguments (Raft Paper: Section 5.2 & 5.4)
struct RequestVoteArgs {
    int term;            // Candidate's term
    int candidateId;     // Candidate requesting vote
    int lastLogIndex;    // Index of candidate's last log entry
    int lastLogTerm;     // Term of candidate's last log entry
};

// RequestVote RPC reply
struct RequestVoteReply {
    int term;            // Current term, for candidate to update itself
    bool voteGranted;    // True means candidate received vote
};

// AppendEntries RPC arguments (Raft Paper: Section 5.3)
// Also used for heartbeats (when entries is empty)
struct AppendEntriesArgs {
    int term;                     // Leader's term
    int leaderId;                 // So followers can redirect clients
    int prevLogIndex;             // Index of log entry immediately preceding new ones
    int prevLogTerm;              // Term of prevLogIndex entry
    std::vector<LogEntry> entries; // Log entries to store (empty for heartbeat)
    int leaderCommit;             // Leader's commitIndex
};

// AppendEntries RPC reply
struct AppendEntriesReply {
    int term;            // Current term, for leader to update itself
    bool success;        // True if follower contained entry matching prevLogIndex and prevLogTerm
    
    // Optimization differentiator:
    // Helps the leader reconcile logs faster by returning the follower's match index
    int matchIndex;      
};

} // namespace raft