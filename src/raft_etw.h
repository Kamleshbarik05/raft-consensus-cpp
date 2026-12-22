#pragma once

#include <cstdint>

namespace raft {

// ETW Keywords for subsystem filtering in WPR / WPA
constexpr uint64_t kEtwKwElection    = 0x01;
constexpr uint64_t kEtwKwReplication = 0x02;
constexpr uint64_t kEtwKwPersistence = 0x04;
constexpr uint64_t kEtwKwRpc         = 0x08;
constexpr uint64_t kEtwKwState       = 0x10;
constexpr uint64_t kEtwKwSnapshot    = 0x20;
constexpr uint64_t kEtwKwAll         = 0x3F;

// Refcounted process-wide ETW TraceLogging provider registration (no-op on non-Windows)
void EtwAcquire();
void EtwRelease();
bool EtwIsEnabled(uint64_t keyword = kEtwKwAll);

// Leader election events
void EtwLeaderElectionStarted(int node_id, int term, int last_log_index, int last_log_term);
void EtwLeaderElectionCompleted(int node_id, int term, bool won, int votes_received, int64_t duration_us);

// Heartbeat events
void EtwHeartbeatSent(int node_id, int peer_id, int term, int commit_index, int64_t duration_us, bool success);
void EtwHeartbeatReceived(int node_id, int leader_id, int term, int commit_index, int64_t duration_us, bool success);

// Log replication events
void EtwLogReplicationStarted(int node_id, int peer_id, int term, int prev_log_index, int entry_count);
void EtwLogReplicationCompleted(int node_id, int peer_id, int term, int match_index, int entry_count, int64_t duration_us, bool success);

// Log persistence events
void EtwLogPersistenceStarted(int node_id, int term, int log_size);
void EtwLogPersistenceCompleted(int node_id, int term, int log_size, int64_t duration_us, bool success);

// Snapshot creation events (schema hooks for future log compaction support)
void EtwSnapshotCreationStarted(int node_id, int term, int last_included_index);
void EtwSnapshotCreationCompleted(int node_id, int term, int last_included_index, int64_t duration_us, bool success);

// State transition and ReadIndex events
void EtwNodeStateTransition(int node_id, const char* old_state, const char* new_state, int term);
void EtwReadIndexCompleted(int node_id, int term, int read_index, int64_t duration_us, bool success);

// RPC processing events
void EtwRpcRequestProcessed(int node_id, const char* rpc_type, int term, int64_t duration_us, bool accepted);
void EtwRpcResponseReceived(int node_id, int peer_id, const char* rpc_type, int term, int attempt, int64_t duration_us, const char* status);

} // namespace raft
