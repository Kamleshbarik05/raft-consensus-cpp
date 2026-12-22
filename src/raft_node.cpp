#include "raft_node.h"
#include "network_router.h"
#include "raft_etw.h"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>

namespace raft {

namespace {
std::mt19937& BackoffRng() {
    thread_local std::mt19937 gen(std::random_device{}());
    return gen;
}

const char* StateToString(NodeState state) {
    switch (state) {
        case NodeState::Follower:  return "Follower";
        case NodeState::Candidate: return "Candidate";
        case NodeState::Leader:    return "Leader";
    }
    return "Unknown";
}
} // namespace

RaftNode::RaftNode(int id, const std::vector<int>& peers, NetworkRouter* router)
    : id_(id), peers_(peers), router_(router), running_(false),
      current_term_(0), voted_for_(-1), commit_index_(0), last_applied_(0),
      state_(NodeState::Follower),
      dispatcher_(std::make_unique<CommandDispatcher>(1)),
      rpc_pool_(std::make_unique<CommandDispatcher>(4)) {
    EtwAcquire();

    // Add a dummy entry at log index 0 so that logs are 1-indexed (matches the paper!)
    log_.push_back({0, "DUMMY"});

    // Load state from disk if it exists (Recovery!)
    ReadPersist();
    atomic_term_.store(current_term_);
    atomic_state_.store(state_);

    // Seed and generate randomized election timeout (e.g. 150ms - 300ms)
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> distrib(150, 300);
    election_timeout_ = std::chrono::milliseconds(distrib(gen));

    for (int peer : peers_) {
        peer_breakers_[peer] = std::make_unique<PeerCircuitBreaker>(
            rpc_config_.breaker_failure_threshold,
            rpc_config_.breaker_cooldown);
    }
}

RaftNode::~RaftNode() {
    Stop();
    if (dispatcher_) {
        dispatcher_->Stop();
    }
    EtwRelease();
}

void RaftNode::Start() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (running_.load()) {
            return;
        }
        {
            std::lock_guard<std::mutex> slock(stop_mutex_);
            running_.store(true);
        }
        ResetElectionTimeout();
        for (auto& kv : peer_breakers_) {
            kv.second->Reset();
        }
        dispatcher_->Start();
        rpc_pool_->Start();
        election_thread_ = std::thread(&RaftNode::RunElectionTimer, this);
        heartbeat_thread_ = std::thread(&RaftNode::RunHeartbeatTimer, this);
        apply_thread_ = std::thread(&RaftNode::RunApplyLoop, this);
    }
}

void RaftNode::Stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.load()) {
            return;
        }
        {
            std::lock_guard<std::mutex> slock(stop_mutex_);
            running_.store(false);
        }
    }
    stop_cv_.notify_all();

    if (election_thread_.joinable()) {
        election_thread_.join();
    }
    if (heartbeat_thread_.joinable()) {
        heartbeat_thread_.join();
    }
    if (apply_thread_.joinable()) {
        apply_thread_.join();
    }
    if (rpc_pool_) {
        rpc_pool_->Stop();
    }
}

void RaftNode::SetRpcConfig(const RpcConfig& config) {
    std::lock_guard<std::mutex> lock(config_mutex_);
    rpc_config_ = config;
    for (auto& kv : peer_breakers_) {
        kv.second->Configure(rpc_config_.breaker_failure_threshold, rpc_config_.breaker_cooldown);
    }
}

RpcConfig RaftNode::GetRpcConfig() const {
    std::lock_guard<std::mutex> lock(config_mutex_);
    return rpc_config_;
}

RpcStats RaftNode::GetRpcStats() const {
    RpcStats stats;
    stats.attempts = rpc_attempts_.load();
    stats.retries = rpc_retries_.load();
    stats.successes = rpc_successes_.load();
    stats.timeouts_or_drops = rpc_timeouts_or_drops_.load();
    stats.breaker_rejected = rpc_breaker_rejected_.load();
    return stats;
}

BreakerState RaftNode::GetPeerBreakerState(int peer_id) const {
    auto it = peer_breakers_.find(peer_id);
    if (it == peer_breakers_.end()) {
        return BreakerState::Closed;
    }
    return it->second->GetState();
}

uint64_t RaftNode::GetPeerBreakerRejectedCount(int peer_id) const {
    auto it = peer_breakers_.find(peer_id);
    if (it == peer_breakers_.end()) {
        return 0;
    }
    return it->second->GetRejectedCount();
}

uint64_t RaftNode::GetPeerBreakerTripCount(int peer_id) const {
    auto it = peer_breakers_.find(peer_id);
    if (it == peer_breakers_.end()) {
        return 0;
    }
    return it->second->GetTripCount();
}

std::chrono::milliseconds RaftNode::ComputeBackoffWithJitter(int attempt, const RpcConfig& cfg) const {
    if (cfg.base_backoff.count() <= 0 || cfg.max_backoff.count() <= 0) {
        return std::chrono::milliseconds(0);
    }
    long long exp_ms = static_cast<long long>(cfg.base_backoff.count()) * (1LL << std::min(attempt, 10));
    exp_ms = std::min(exp_ms, static_cast<long long>(cfg.max_backoff.count()));
    long long half_ms = std::max(1LL, exp_ms / 2);
    if (half_ms >= exp_ms) {
        return std::chrono::milliseconds(exp_ms);
    }
    std::uniform_int_distribution<long long> jitter_dist(half_ms, exp_ms);
    return std::chrono::milliseconds(jitter_dist(BackoffRng()));
}

bool RaftNode::SleepInterruptible(std::chrono::milliseconds duration) {
    if (duration.count() <= 0) {
        return running_.load();
    }
    std::unique_lock<std::mutex> lk(stop_mutex_);
    stop_cv_.wait_for(lk, duration, [this]() { return !running_.load(); });
    return running_.load();
}

std::optional<RequestVoteReply> RaftNode::SendRequestVoteWithRetry(
    int peer,
    const RequestVoteArgs& args,
    const std::function<bool()>& should_continue) {
    if (!running_.load() || !should_continue()) {
        return std::nullopt;
    }

    PeerCircuitBreaker* breaker = nullptr;
    auto bit = peer_breakers_.find(peer);
    if (bit != peer_breakers_.end()) {
        breaker = bit->second.get();
    }

    bool is_probe = false;
    if (breaker) {
        BreakerDecision decision = breaker->AllowRequest();
        if (decision == BreakerDecision::Rejected) {
            rpc_breaker_rejected_.fetch_add(1);
            if (EtwIsEnabled(kEtwKwRpc)) {
                EtwRpcResponseReceived(id_, peer, "RequestVote", args.term, 0, 0, "CircuitOpen");
            }
            return std::nullopt;
        }
        is_probe = (decision == BreakerDecision::ProbeHalfOpen);
    }

    RpcConfig cfg = GetRpcConfig();
    int max_attempts = is_probe ? 1 : (1 + std::max(0, cfg.max_retries));

    for (int attempt = 0; attempt < max_attempts; ++attempt) {
        if (!running_.load() || !should_continue()) {
            if (is_probe && breaker) {
                breaker->CancelProbe();
            }
            return std::nullopt;
        }

        rpc_attempts_.fetch_add(1);
        if (attempt > 0) {
            rpc_retries_.fetch_add(1);
        }

        const bool etw_rpc = EtwIsEnabled(kEtwKwRpc);
        auto t0 = etw_rpc ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        auto reply = router_->SendRequestVote(id_, peer, args, cfg.rpc_timeout);
        if (etw_rpc) {
            auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count();
            EtwRpcResponseReceived(
                id_, peer, "RequestVote", args.term, attempt + 1, dur_us,
                reply.has_value() ? "OK" : "TimeoutOrDrop");
        }
        if (reply.has_value()) {
            rpc_successes_.fetch_add(1);
            if (breaker) {
                breaker->RecordSuccess();
            }
            return reply;
        }

        rpc_timeouts_or_drops_.fetch_add(1);

        if (attempt + 1 < max_attempts) {
            auto delay = ComputeBackoffWithJitter(attempt, cfg);
            if (!SleepInterruptible(delay) || !should_continue()) {
                if (is_probe && breaker) {
                    breaker->CancelProbe();
                }
                return std::nullopt;
            }
        }
    }

    if (breaker) {
        breaker->RecordFailure();
    }
    return std::nullopt;
}

std::optional<AppendEntriesReply> RaftNode::SendAppendEntriesWithRetry(
    int peer,
    const AppendEntriesArgs& args,
    const std::function<bool()>& should_continue) {
    if (!running_.load() || !should_continue()) {
        return std::nullopt;
    }

    PeerCircuitBreaker* breaker = nullptr;
    auto bit = peer_breakers_.find(peer);
    if (bit != peer_breakers_.end()) {
        breaker = bit->second.get();
    }

    bool is_probe = false;
    if (breaker) {
        BreakerDecision decision = breaker->AllowRequest();
        if (decision == BreakerDecision::Rejected) {
            rpc_breaker_rejected_.fetch_add(1);
            if (EtwIsEnabled(kEtwKwRpc)) {
                EtwRpcResponseReceived(
                    id_, peer, args.entries.empty() ? "Heartbeat" : "AppendEntries",
                    args.term, 0, 0, "CircuitOpen");
            }
            return std::nullopt;
        }
        is_probe = (decision == BreakerDecision::ProbeHalfOpen);
    }

    RpcConfig cfg = GetRpcConfig();
    int max_attempts = is_probe ? 1 : (1 + std::max(0, cfg.max_retries));

    for (int attempt = 0; attempt < max_attempts; ++attempt) {
        if (!running_.load() || !should_continue()) {
            if (is_probe && breaker) {
                breaker->CancelProbe();
            }
            return std::nullopt;
        }

        rpc_attempts_.fetch_add(1);
        if (attempt > 0) {
            rpc_retries_.fetch_add(1);
        }

        const bool etw_rpc = EtwIsEnabled(kEtwKwRpc);
        auto t0 = etw_rpc ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        auto reply = router_->SendAppendEntries(id_, peer, args, cfg.rpc_timeout);
        if (etw_rpc) {
            auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count();
            EtwRpcResponseReceived(
                id_, peer, args.entries.empty() ? "Heartbeat" : "AppendEntries",
                args.term, attempt + 1, dur_us,
                reply.has_value() ? "OK" : "TimeoutOrDrop");
        }
        if (reply.has_value()) {
            rpc_successes_.fetch_add(1);
            if (breaker) {
                breaker->RecordSuccess();
            }
            return reply;
        }

        rpc_timeouts_or_drops_.fetch_add(1);

        if (attempt + 1 < max_attempts) {
            auto delay = ComputeBackoffWithJitter(attempt, cfg);
            if (!SleepInterruptible(delay) || !should_continue()) {
                if (is_probe && breaker) {
                    breaker->CancelProbe();
                }
                return std::nullopt;
            }
        }
    }

    if (breaker) {
        breaker->RecordFailure();
    }
    return std::nullopt;
}

// Client proposes a state change (write request)
bool RaftNode::Propose(const std::string& command) {
    int term = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.load() || state_ != NodeState::Leader) {
            return false;
        }
        term = current_term_;
        log_.push_back({current_term_, command});
        Persist(); // Save the log change!

        ReplicateLogs();
    }
    std::cout << "[Node " << id_ << " - LEADER] Client proposed: " << command << " in Term " << term << std::endl;
    return true;
}

// Client reads a state value (Read Index Optimization)
std::optional<std::string> RaftNode::Read(const std::string& key) {
    const bool etw_read = EtwIsEnabled(kEtwKwRpc | kEtwKwState);
    auto read_t0 = etw_read ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    int term = 0;
    int readIndex = 0;
    int votes_needed = 0;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.load() || state_ != NodeState::Leader) {
            return std::nullopt; // Only leaders serve reads
        }
        term = current_term_;
        readIndex = commit_index_;
        votes_needed = static_cast<int>(peers_.size() + 1) / 2 + 1;
    }

    // 1. Quorum verification of leadership: send heartbeats during the read
    auto confirmations = std::make_shared<int>(1); // Count self
    auto completed = std::make_shared<int>(0);
    auto mtx = std::make_shared<std::mutex>();
    auto cv = std::make_shared<std::condition_variable>();
    auto done = std::make_shared<bool>(false);
    auto all_finished = std::make_shared<bool>(false);
    auto cancelled = std::make_shared<std::atomic<bool>>(false);
    const int total_peers = static_cast<int>(peers_.size());

    if (total_peers == 0) {
        *done = true;
    }

    for (int peer : peers_) {
        int prevLogIndex = 0;
        int prevLogTerm = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_.load() || state_ != NodeState::Leader || current_term_ != term) {
                cancelled->store(true);
                return std::nullopt;
            }
            prevLogIndex = next_index_[peer] - 1;
            prevLogTerm = log_[prevLogIndex].term;
        }

        AppendEntriesArgs args;
        args.term = term;
        args.leaderId = id_;
        args.prevLogIndex = prevLogIndex;
        args.prevLogTerm = prevLogTerm;
        args.entries = {}; // Empty heartbeat
        args.leaderCommit = readIndex;

        rpc_pool_->Submit(std::make_unique<OutboundRpcCommand>(
            [this, peer, term, args, confirmations, completed, total_peers, votes_needed, mtx, cv, done, all_finished, cancelled]() {
                auto reply = SendAppendEntriesWithRetry(
                    peer,
                    args,
                    [this, term, cancelled]() {
                        return !cancelled->load() &&
                               running_.load() &&
                               atomic_state_.load() == NodeState::Leader &&
                               atomic_term_.load() == term;
                    });

                std::lock_guard<std::mutex> lock(*mtx);
                if (reply.has_value() && reply->success) {
                    (*confirmations)++;
                    if (*confirmations >= votes_needed) {
                        *done = true;
                        cv->notify_all();
                    }
                }
                (*completed)++;
                if (*completed >= total_peers) {
                    *all_finished = true;
                    cv->notify_all();
                }
            }));
    }

    // Block waiting for quorum confirmations (with a 200ms timeout)
    {
        std::unique_lock<std::mutex> ulock(*mtx);
        cv->wait_for(ulock, std::chrono::milliseconds(200), [done, all_finished]() {
            return *done || *all_finished;
        });
        cancelled->store(true);
        if (!*done) {
            if (etw_read) {
                auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - read_t0).count();
                EtwReadIndexCompleted(id_, term, readIndex, dur_us, false);
            }
            std::cout << "[Node " << id_ << " - LEADER] Read Index failed: Heartbeat quorum timeout!" << std::endl;
            return std::nullopt; // Failed to confirm leadership in time
        }
    }

    // 2. Wait until our local State Machine has caught up to the readIndex
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_.load() || state_ != NodeState::Leader || current_term_ != term) {
                if (etw_read) {
                    auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - read_t0).count();
                    EtwReadIndexCompleted(id_, term, readIndex, dur_us, false);
                }
                return std::nullopt;
            }
            if (last_applied_ >= readIndex) {
                if (etw_read) {
                    auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - read_t0).count();
                    EtwReadIndexCompleted(id_, term, readIndex, dur_us, true);
                }
                auto it = state_machine_.find(key);
                if (it != state_machine_.end()) {
                    return it->second;
                }
                return ""; // Key not found
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return std::nullopt;
}

int RaftNode::GetId() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return id_;
}

NodeState RaftNode::GetState() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return state_;
}

int RaftNode::GetCurrentTerm() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return current_term_;
}

int RaftNode::GetVotedFor() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return voted_for_;
}

int RaftNode::GetLogSize() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<int>(log_.size());
}

LogEntry RaftNode::GetLogEntry(int index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index < 0 || index >= static_cast<int>(log_.size())) {
        return {0, ""};
    }
    return log_[index];
}

std::string RaftNode::GetStateValue(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = state_machine_.find(key);
    if (it != state_machine_.end()) {
        return it->second;
    }
    return "";
}

void RaftNode::TransitionToFollower(int term) {
    NodeState prev_state = state_;
    if (election_active_) {
        if (EtwIsEnabled(kEtwKwElection)) {
            auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - election_start_time_).count();
            EtwLeaderElectionCompleted(id_, current_term_, false, 0, dur_us);
        }
        election_active_ = false;
    }
    state_ = NodeState::Follower;
    current_term_ = term;
    voted_for_ = -1;
    atomic_state_.store(state_);
    atomic_term_.store(current_term_);
    if (prev_state != state_ && EtwIsEnabled(kEtwKwState)) {
        EtwNodeStateTransition(id_, StateToString(prev_state), StateToString(state_), current_term_);
    }
    Persist();
    std::cout << "[Node " << id_ << "] Transformed to Follower, Term: " << current_term_ << std::endl;
}

void RaftNode::TransitionToCandidate() {
    NodeState prev_state = state_;
    state_ = NodeState::Candidate;
    current_term_++;
    voted_for_ = id_;
    atomic_state_.store(state_);
    atomic_term_.store(current_term_);
    if (EtwIsEnabled(kEtwKwState)) {
        EtwNodeStateTransition(id_, StateToString(prev_state), StateToString(state_), current_term_);
    }
    Persist();
    ResetElectionTimeout();
    std::cout << "[Node " << id_ << "] Transformed to Candidate, Term: " << current_term_ << std::endl;
}

void RaftNode::TransitionToLeader() {
    NodeState prev_state = state_;
    state_ = NodeState::Leader;
    atomic_state_.store(state_);
    if (prev_state != state_ && EtwIsEnabled(kEtwKwState)) {
        EtwNodeStateTransition(id_, StateToString(prev_state), StateToString(state_), current_term_);
    }
    std::cout << "[Node " << id_ << "] Transformed to LEADER, Term: " << current_term_ << std::endl;

    for (int peer : peers_) {
        next_index_[peer] = static_cast<int>(log_.size());
        match_index_[peer] = 0;
        auto bit = peer_breakers_.find(peer);
        if (bit != peer_breakers_.end()) {
            bit->second->Reset();
        }
    }

    // Append a no-op entry in the new term (Raft Section 5.4.2 / Section 8) so
    // any previously replicated entries from older terms are committed once quorum
    // acknowledges this term's entry.
    log_.push_back({current_term_, "NOOP"});
    Persist();
}

void RaftNode::ResetElectionTimeout() {
    last_heartbeat_time_ = std::chrono::steady_clock::now();
    std::uniform_int_distribution<> distrib(150, 300);
    election_timeout_ = std::chrono::milliseconds(distrib(BackoffRng()));
}

void RaftNode::RunElectionTimer() {
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_.load()) {
                break;
            }
            if (state_ != NodeState::Leader) {
                auto now = std::chrono::steady_clock::now();
                auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_heartbeat_time_);
                if (elapsed >= election_timeout_) {
                    std::cout << "[Node " << id_ << "] Election timeout expired. Starting election!" << std::endl;
                    TransitionToCandidate();
                    StartElection();
                }
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void RaftNode::StartElection() {
    int term = current_term_;
    int candidateId = id_;
    int lastLogIndex = static_cast<int>(log_.size()) - 1;
    int lastLogTerm = log_[lastLogIndex].term;

    election_active_ = true;
    election_start_time_ = std::chrono::steady_clock::now();
    if (EtwIsEnabled(kEtwKwElection)) {
        EtwLeaderElectionStarted(id_, term, lastLogIndex, lastLogTerm);
    }

    auto votes_received = std::make_shared<int>(1);
    auto votes_needed = static_cast<int>(peers_.size() + 1) / 2 + 1;

    for (int peer : peers_) {
        RequestVoteArgs args;
        args.term = term;
        args.candidateId = candidateId;
        args.lastLogIndex = lastLogIndex;
        args.lastLogTerm = lastLogTerm;

        rpc_pool_->Submit(std::make_unique<OutboundRpcCommand>(
            [this, peer, term, args, votes_received, votes_needed]() {
                auto reply = SendRequestVoteWithRetry(
                    peer,
                    args,
                    [this, term]() {
                        return running_.load() &&
                               atomic_state_.load() == NodeState::Candidate &&
                               atomic_term_.load() == term;
                    });

                if (reply.has_value()) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!running_.load()) {
                        return;
                    }
                    if (state_ == NodeState::Candidate && current_term_ == term) {
                        if (reply->term > current_term_) {
                            TransitionToFollower(reply->term);
                            return;
                        }
                        if (reply->voteGranted) {
                            (*votes_received)++;
                            if (*votes_received >= votes_needed) {
                                if (election_active_ && EtwIsEnabled(kEtwKwElection)) {
                                    auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                        std::chrono::steady_clock::now() - election_start_time_).count();
                                    EtwLeaderElectionCompleted(id_, current_term_, true, *votes_received, dur_us);
                                }
                                election_active_ = false;
                                TransitionToLeader();
                                SendHeartbeats();
                            }
                        }
                    }
                }
            }));
    }
}

void RaftNode::RunHeartbeatTimer() {
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_.load()) {
                break;
            }
            if (state_ == NodeState::Leader) {
                SendHeartbeats();
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

void RaftNode::SendHeartbeats() {
    ReplicateLogs();
}

void RaftNode::ReplicateLogs() {
    int term = current_term_;
    int leaderId = id_;
    int commitIndex = commit_index_;

    for (int peer : peers_) {
        int prevLogIndex = next_index_[peer] - 1;
        int prevLogTerm = log_[prevLogIndex].term;

        std::vector<LogEntry> entries;
        for (int i = next_index_[peer]; i < static_cast<int>(log_.size()); ++i) {
            entries.push_back(log_[i]);
        }

        AppendEntriesArgs args;
        args.term = term;
        args.leaderId = leaderId;
        args.prevLogIndex = prevLogIndex;
        args.prevLogTerm = prevLogTerm;
        args.entries = std::move(entries);
        args.leaderCommit = commitIndex;

        rpc_pool_->Submit(std::make_unique<OutboundRpcCommand>(
            [this, peer, term, prevLogIndex, commitIndex, args]() {
                const int entry_count = static_cast<int>(args.entries.size());
                const bool is_heartbeat = (entry_count == 0);
                const bool etw_rep = EtwIsEnabled(kEtwKwReplication | kEtwKwRpc);
                if (etw_rep && !is_heartbeat) {
                    EtwLogReplicationStarted(id_, peer, term, prevLogIndex, entry_count);
                }
                auto t0 = etw_rep ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

                auto reply = SendAppendEntriesWithRetry(
                    peer,
                    args,
                    [this, term]() {
                        return running_.load() &&
                               atomic_state_.load() == NodeState::Leader &&
                               atomic_term_.load() == term;
                    });

                if (etw_rep) {
                    auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - t0).count();
                    const bool ok = reply.has_value() && reply->success;
                    if (is_heartbeat) {
                        EtwHeartbeatSent(id_, peer, term, commitIndex, dur_us, ok);
                    } else {
                        EtwLogReplicationCompleted(
                            id_, peer, term,
                            reply.has_value() ? reply->matchIndex : -1,
                            entry_count, dur_us, ok);
                    }
                }

                if (reply.has_value()) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!running_.load()) {
                        return;
                    }
                    if (state_ == NodeState::Leader && current_term_ == term) {
                        if (reply->term > current_term_) {
                            TransitionToFollower(reply->term);
                            return;
                        }
                        if (reply->success) {
                            if (reply->matchIndex > match_index_[peer]) {
                                match_index_[peer] = reply->matchIndex;
                            }
                            next_index_[peer] = std::max(next_index_[peer], reply->matchIndex + 1);

                            for (int N = static_cast<int>(log_.size()) - 1; N > commit_index_; --N) {
                                if (log_[N].term == current_term_) {
                                    int count = 1;
                                    for (int p : peers_) {
                                        if (match_index_[p] >= N) {
                                            count++;
                                        }
                                    }
                                    if (count >= static_cast<int>(peers_.size() + 1) / 2 + 1) {
                                        commit_index_ = N;
                                        std::cout << "[Node " << id_ << " - LEADER] Updated CommitIndex to " << commit_index_ << std::endl;
                                        break;
                                    }
                                }
                            }
                        } else {
                            if (next_index_[peer] > 1 && prevLogIndex == next_index_[peer] - 1) {
                                next_index_[peer]--;
                            }
                        }
                    }
                }
            }));
    }
}

void RaftNode::RunApplyLoop() {
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_.load()) {
                break;
            }

            while (commit_index_ > last_applied_) {
                last_applied_++;
                const auto& cmd = log_[last_applied_].command;

                if (cmd == "NOOP") {
                    // Raft Section 5.4.2 leader no-op barrier; no KV mutation.
                } else if (cmd.rfind("SET ", 0) == 0) {
                    size_t first_space = cmd.find(' ');
                    size_t second_space = cmd.find(' ', first_space + 1);
                    if (first_space != std::string::npos && second_space != std::string::npos) {
                        std::string key = cmd.substr(first_space + 1, second_space - first_space - 1);
                        std::string val = cmd.substr(second_space + 1);
                        state_machine_[key] = val;
                        std::cout << "[Node " << id_ << " - STATE MACHINE] Applied: " << cmd
                                  << " (state_machine[\"" << key << "\"] = \"" << val << "\")" << std::endl;
                    }
                } else {
                    state_machine_[cmd] = "APPLIED";
                    std::cout << "[Node " << id_ << " - STATE MACHINE] Applied generic: " << cmd << std::endl;
                }
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void RaftNode::Persist() {
    const bool etw_persist = EtwIsEnabled(kEtwKwPersistence);
    const int log_count = static_cast<int>(log_.size() - 1);
    auto t0 = etw_persist ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    if (etw_persist) {
        EtwLogPersistenceStarted(id_, current_term_, log_count);
    }

    std::string filename = "node_" + std::to_string(id_) + "_state.txt";
    std::ofstream out(filename, std::ios::trunc);
    bool ok = false;
    if (out.is_open()) {
        out << current_term_ << " " << voted_for_ << "\n";
        out << (log_.size() - 1) << "\n";
        for (size_t i = 1; i < log_.size(); ++i) {
            out << log_[i].term << " " << log_[i].command << "\n";
        }
        ok = out.good();
        out.close();
    }

    if (etw_persist) {
        auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count();
        EtwLogPersistenceCompleted(id_, current_term_, log_count, dur_us, ok);
    }
}

void RaftNode::ReadPersist() {
    std::string filename = "node_" + std::to_string(id_) + "_state.txt";
    std::ifstream in(filename);
    if (in.is_open()) {
        log_.clear();
        log_.push_back({0, "DUMMY"});

        in >> current_term_ >> voted_for_;
        size_t log_size = 0;
        in >> log_size;

        std::string line;
        std::getline(in, line);
        for (size_t i = 0; i < log_size; ++i) {
            std::getline(in, line);
            if (!line.empty()) {
                std::stringstream ss(line);
                int term = 0;
                std::string command;
                ss >> term;
                std::getline(ss, command);
                if (!command.empty() && command[0] == ' ') {
                    command = command.substr(1);
                }
                log_.push_back({term, command});
            }
        }
        in.close();
        std::cout << "[Node " << id_ << " - RECOVERY] Recovered state from disk (Term: " << current_term_
                  << ", VotedFor: " << voted_for_ << ", Log Size: " << log_size << ")" << std::endl;
    }
}

// --- Command execution implementation ---
void RequestVoteCommand::execute() {
    promise_.set_value(receiver_->ProcessRequestVote(args_));
}

void AppendEntriesCommand::execute() {
    promise_.set_value(receiver_->ProcessAppendEntries(args_));
}

void HeartbeatCommand::execute() {
    promise_.set_value(receiver_->ProcessAppendEntries(args_));
}

// --- Synchronous RPC Handlers (Redirection via Command Dispatcher) ---
RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
    std::promise<RequestVoteReply> promise;
    std::future<RequestVoteReply> future = promise.get_future();
    if (!dispatcher_->Submit(std::make_unique<RequestVoteCommand>(this, args, std::move(promise)))) {
        return {GetCurrentTerm(), false};
    }
    return future.get();
}

AppendEntriesReply RaftNode::HandleAppendEntries(const AppendEntriesArgs& args) {
    std::promise<AppendEntriesReply> promise;
    std::future<AppendEntriesReply> future = promise.get_future();
    bool submitted = false;
    if (args.entries.empty()) {
        submitted = dispatcher_->Submit(std::make_unique<HeartbeatCommand>(this, args, std::move(promise)));
    } else {
        submitted = dispatcher_->Submit(std::make_unique<AppendEntriesCommand>(this, args, std::move(promise)));
    }
    if (!submitted) {
        return {GetCurrentTerm(), false, 0};
    }
    return future.get();
}

std::optional<RequestVoteReply> RaftNode::HandleRequestVoteWithTimeout(
    const RequestVoteArgs& args,
    std::chrono::milliseconds timeout) {
    if (!running_.load()) {
        return std::nullopt;
    }
    std::promise<RequestVoteReply> promise;
    std::future<RequestVoteReply> future = promise.get_future();
    if (!dispatcher_->Submit(std::make_unique<RequestVoteCommand>(this, args, std::move(promise)))) {
        return std::nullopt;
    }
    if (timeout.count() > 0) {
        if (future.wait_for(timeout) != std::future_status::ready) {
            return std::nullopt;
        }
    }
    if (!running_.load()) {
        return std::nullopt;
    }
    return future.get();
}

std::optional<AppendEntriesReply> RaftNode::HandleAppendEntriesWithTimeout(
    const AppendEntriesArgs& args,
    std::chrono::milliseconds timeout) {
    if (!running_.load()) {
        return std::nullopt;
    }
    std::promise<AppendEntriesReply> promise;
    std::future<AppendEntriesReply> future = promise.get_future();
    bool submitted = false;
    if (args.entries.empty()) {
        submitted = dispatcher_->Submit(std::make_unique<HeartbeatCommand>(this, args, std::move(promise)));
    } else {
        submitted = dispatcher_->Submit(std::make_unique<AppendEntriesCommand>(this, args, std::move(promise)));
    }
    if (!submitted) {
        return std::nullopt;
    }
    if (timeout.count() > 0) {
        if (future.wait_for(timeout) != std::future_status::ready) {
            return std::nullopt;
        }
    }
    if (!running_.load()) {
        return std::nullopt;
    }
    return future.get();
}

// --- Internal RPC processing ---
RequestVoteReply RaftNode::ProcessRequestVote(const RequestVoteArgs& args) {
    const bool etw_rpc = EtwIsEnabled(kEtwKwRpc);
    auto t0 = etw_rpc ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

    std::lock_guard<std::mutex> lock(mutex_);
    RequestVoteReply reply;
    reply.voteGranted = false;

    if (!running_.load()) {
        reply.term = current_term_;
        if (etw_rpc) {
            auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count();
            EtwRpcRequestProcessed(id_, "RequestVote", args.term, dur_us, false);
        }
        return reply;
    }

    if (args.term < current_term_) {
        reply.term = current_term_;
        if (etw_rpc) {
            auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count();
            EtwRpcRequestProcessed(id_, "RequestVote", args.term, dur_us, false);
        }
        return reply;
    }

    if (args.term > current_term_) {
        TransitionToFollower(args.term);
    }

    int lastLogIndex = static_cast<int>(log_.size()) - 1;
    int lastLogTerm = log_[lastLogIndex].term;

    bool logUpToDate = false;
    if (args.lastLogTerm > lastLogTerm) {
        logUpToDate = true;
    } else if (args.lastLogTerm == lastLogTerm && args.lastLogIndex >= lastLogIndex) {
        logUpToDate = true;
    }

    if (logUpToDate && (voted_for_ == -1 || voted_for_ == args.candidateId)) {
        voted_for_ = args.candidateId;
        Persist();
        reply.voteGranted = true;
        ResetElectionTimeout();
        std::cout << "[Node " << id_ << "] Voted for Node " << args.candidateId << " in Term " << current_term_ << std::endl;
    }

    reply.term = current_term_;
    if (etw_rpc) {
        auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count();
        EtwRpcRequestProcessed(id_, "RequestVote", args.term, dur_us, reply.voteGranted);
    }
    return reply;
}

AppendEntriesReply RaftNode::ProcessAppendEntries(const AppendEntriesArgs& args) {
    const bool etw_rpc = EtwIsEnabled(kEtwKwRpc | kEtwKwReplication);
    const bool is_heartbeat = args.entries.empty();
    auto t0 = etw_rpc ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

    std::lock_guard<std::mutex> lock(mutex_);
    AppendEntriesReply reply;
    reply.success = false;

    auto emit_etw = [&](bool ok) {
        if (!etw_rpc) {
            return;
        }
        auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count();
        const char* rpc_name = is_heartbeat ? "Heartbeat" : "AppendEntries";
        EtwRpcRequestProcessed(id_, rpc_name, args.term, dur_us, ok);
        if (is_heartbeat) {
            EtwHeartbeatReceived(id_, args.leaderId, args.term, args.leaderCommit, dur_us, ok);
        }
    };

    if (!running_.load()) {
        reply.term = current_term_;
        reply.matchIndex = static_cast<int>(log_.size()) - 1;
        emit_etw(false);
        return reply;
    }

    if (args.term < current_term_) {
        reply.term = current_term_;
        reply.matchIndex = static_cast<int>(log_.size()) - 1;
        emit_etw(false);
        return reply;
    }

    if (args.term > current_term_ || state_ != NodeState::Follower) {
        TransitionToFollower(args.term);
    }
    ResetElectionTimeout();

    if (args.prevLogIndex >= static_cast<int>(log_.size())) {
        reply.term = current_term_;
        reply.matchIndex = static_cast<int>(log_.size()) - 1;
        emit_etw(false);
        return reply;
    }

    if (log_[args.prevLogIndex].term != args.prevLogTerm) {
        reply.term = current_term_;
        reply.matchIndex = args.prevLogIndex - 1;
        emit_etw(false);
        return reply;
    }

    int index = args.prevLogIndex + 1;
    size_t entry_idx = 0;
    bool log_changed = false;
    for (; entry_idx < args.entries.size(); ++entry_idx, ++index) {
        if (index < static_cast<int>(log_.size())) {
            if (log_[index].term != args.entries[entry_idx].term) {
                log_.erase(log_.begin() + index, log_.end());
                log_changed = true;
                break;
            }
        } else {
            break;
        }
    }

    for (; entry_idx < args.entries.size(); ++entry_idx) {
        log_.push_back(args.entries[entry_idx]);
        log_changed = true;
        std::cout << "[Node " << id_ << " - FOLLOWER] Appended log entry: " << args.entries[entry_idx].command << std::endl;
    }

    if (log_changed) {
        Persist();
    }

    if (args.leaderCommit > commit_index_) {
        int lastNewEntryIndex = static_cast<int>(log_.size()) - 1;
        commit_index_ = std::min(args.leaderCommit, lastNewEntryIndex);
        std::cout << "[Node " << id_ << " - FOLLOWER] Updated CommitIndex to " << commit_index_ << std::endl;
    }

    reply.success = true;
    reply.term = current_term_;
    reply.matchIndex = static_cast<int>(log_.size()) - 1;
    emit_etw(true);
    return reply;
}

} // namespace raft
