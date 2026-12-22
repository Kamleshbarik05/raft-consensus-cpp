#include "raft_etw.h"

#if defined(_WIN32) && defined(RAFT_ENABLE_ETW)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <TraceLoggingProvider.h>
#include <atomic>
#include <mutex>

namespace {

// Provider Name: RaftConsensusEngine
// Provider GUID: {7A3B9C4E-2D1F-4E8A-9C5B-6D4E2F1A8B30}
TRACELOGGING_DEFINE_PROVIDER(
    g_hRaftEtwProvider,
    "RaftConsensusEngine",
    (0x7a3b9c4e, 0x2d1f, 0x4e8a, 0x9c, 0x5b, 0x6d, 0x4e, 0x2f, 0x1a, 0x8b, 0x30));

std::mutex g_etw_mutex;
int g_etw_ref_count = 0;

constexpr UCHAR kEtwLevelInfo = 4;
constexpr UCHAR kEtwLevelVerbose = 5;

inline BOOLEAN ToEtwBool(bool v) {
    return v ? TRUE : FALSE;
}

} // namespace

namespace raft {

void EtwAcquire() {
    std::lock_guard<std::mutex> lock(g_etw_mutex);
    if (g_etw_ref_count == 0) {
        TraceLoggingRegister(g_hRaftEtwProvider);
    }
    ++g_etw_ref_count;
}

void EtwRelease() {
    std::lock_guard<std::mutex> lock(g_etw_mutex);
    if (g_etw_ref_count > 0) {
        --g_etw_ref_count;
        if (g_etw_ref_count == 0) {
            TraceLoggingUnregister(g_hRaftEtwProvider);
        }
    }
}

bool EtwIsEnabled(uint64_t keyword) {
    return TraceLoggingProviderEnabled(g_hRaftEtwProvider, kEtwLevelVerbose, keyword) != FALSE;
}

void EtwLeaderElectionStarted(int node_id, int term, int last_log_index, int last_log_term) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LeaderElectionStarted",
        TraceLoggingLevel(kEtwLevelInfo),
        TraceLoggingKeyword(kEtwKwElection),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(last_log_index, "LastLogIndex"),
        TraceLoggingInt32(last_log_term, "LastLogTerm"));
}

void EtwLeaderElectionCompleted(int node_id, int term, bool won, int votes_received, int64_t duration_us) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LeaderElectionCompleted",
        TraceLoggingLevel(kEtwLevelInfo),
        TraceLoggingKeyword(kEtwKwElection),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingBoolean(ToEtwBool(won), "Won"),
        TraceLoggingInt32(votes_received, "VotesReceived"),
        TraceLoggingInt64(duration_us, "DurationUs"));
}

void EtwHeartbeatSent(int node_id, int peer_id, int term, int commit_index, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "HeartbeatSent",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwReplication | kEtwKwRpc),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(peer_id, "PeerId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(commit_index, "CommitIndex"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwHeartbeatReceived(int node_id, int leader_id, int term, int commit_index, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "HeartbeatReceived",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwReplication | kEtwKwRpc),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(leader_id, "LeaderId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(commit_index, "CommitIndex"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwLogReplicationStarted(int node_id, int peer_id, int term, int prev_log_index, int entry_count) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LogReplicationStarted",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwReplication),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(peer_id, "PeerId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(prev_log_index, "PrevLogIndex"),
        TraceLoggingInt32(entry_count, "EntryCount"));
}

void EtwLogReplicationCompleted(int node_id, int peer_id, int term, int match_index, int entry_count, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LogReplicationCompleted",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwReplication),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(peer_id, "PeerId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(match_index, "MatchIndex"),
        TraceLoggingInt32(entry_count, "EntryCount"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwLogPersistenceStarted(int node_id, int term, int log_size) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LogPersistenceStarted",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwPersistence),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(log_size, "LogSize"));
}

void EtwLogPersistenceCompleted(int node_id, int term, int log_size, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "LogPersistenceCompleted",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwPersistence),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(log_size, "LogSize"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwSnapshotCreationStarted(int node_id, int term, int last_included_index) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "SnapshotCreationStarted",
        TraceLoggingLevel(kEtwLevelInfo),
        TraceLoggingKeyword(kEtwKwSnapshot),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(last_included_index, "LastIncludedIndex"));
}

void EtwSnapshotCreationCompleted(int node_id, int term, int last_included_index, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "SnapshotCreationCompleted",
        TraceLoggingLevel(kEtwLevelInfo),
        TraceLoggingKeyword(kEtwKwSnapshot),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(last_included_index, "LastIncludedIndex"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwNodeStateTransition(int node_id, const char* old_state, const char* new_state, int term) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "NodeStateTransition",
        TraceLoggingLevel(kEtwLevelInfo),
        TraceLoggingKeyword(kEtwKwState),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingString(old_state ? old_state : "Unknown", "OldState"),
        TraceLoggingString(new_state ? new_state : "Unknown", "NewState"),
        TraceLoggingInt32(term, "Term"));
}

void EtwReadIndexCompleted(int node_id, int term, int read_index, int64_t duration_us, bool success) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "ReadIndexCompleted",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwRpc | kEtwKwState),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(read_index, "ReadIndex"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(success), "Success"));
}

void EtwRpcRequestProcessed(int node_id, const char* rpc_type, int term, int64_t duration_us, bool accepted) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "RpcRequestProcessed",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwRpc),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingString(rpc_type ? rpc_type : "Unknown", "RpcType"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingBoolean(ToEtwBool(accepted), "Accepted"));
}

void EtwRpcResponseReceived(int node_id, int peer_id, const char* rpc_type, int term, int attempt, int64_t duration_us, const char* status) {
    TraceLoggingWrite(
        g_hRaftEtwProvider,
        "RpcResponseReceived",
        TraceLoggingLevel(kEtwLevelVerbose),
        TraceLoggingKeyword(kEtwKwRpc),
        TraceLoggingInt32(node_id, "NodeId"),
        TraceLoggingInt32(peer_id, "PeerId"),
        TraceLoggingString(rpc_type ? rpc_type : "Unknown", "RpcType"),
        TraceLoggingInt32(term, "Term"),
        TraceLoggingInt32(attempt, "Attempt"),
        TraceLoggingInt64(duration_us, "DurationUs"),
        TraceLoggingString(status ? status : "Unknown", "Status"));
}

} // namespace raft

#else

namespace raft {

void EtwAcquire() {}
void EtwRelease() {}
bool EtwIsEnabled(uint64_t) { return false; }

void EtwLeaderElectionStarted(int, int, int, int) {}
void EtwLeaderElectionCompleted(int, int, bool, int, int64_t) {}
void EtwHeartbeatSent(int, int, int, int, int64_t, bool) {}
void EtwHeartbeatReceived(int, int, int, int, int64_t, bool) {}
void EtwLogReplicationStarted(int, int, int, int, int) {}
void EtwLogReplicationCompleted(int, int, int, int, int, int64_t, bool) {}
void EtwLogPersistenceStarted(int, int, int) {}
void EtwLogPersistenceCompleted(int, int, int, int64_t, bool) {}
void EtwSnapshotCreationStarted(int, int, int) {}
void EtwSnapshotCreationCompleted(int, int, int, int64_t, bool) {}
void EtwNodeStateTransition(int, const char*, const char*, int) {}
void EtwReadIndexCompleted(int, int, int, int64_t, bool) {}
void EtwRpcRequestProcessed(int, const char*, int, int64_t, bool) {}
void EtwRpcResponseReceived(int, int, const char*, int, int, int64_t, const char*) {}

} // namespace raft

#endif
