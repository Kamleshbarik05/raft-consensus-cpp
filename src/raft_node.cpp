#include "raft_node.h"
#include "network_router.h"
#include <iostream>
#include <fstream>
#include <sstream>
#include <random>
#include <algorithm>
#include <atomic>
#include <condition_variable>

namespace raft {

RaftNode::RaftNode(int id, const std::vector<int>& peers, NetworkRouter* router)
    : id_(id), peers_(peers), router_(router), running_(false),
      current_term_(0), voted_for_(-1), commit_index_(0), last_applied_(0),
      state_(NodeState::Follower), dispatcher_(std::make_unique<CommandDispatcher>(1)) {
    
    // Add a dummy entry at log index 0 so that logs are 1-indexed (matches the paper!)
    log_.push_back({0, "DUMMY"});
    
    // Load state from disk if it exists (Recovery!)
    ReadPersist();
    
    // Seed and generate randomized election timeout (e.g. 150ms - 300ms)
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> distrib(150, 300);
    election_timeout_ = std::chrono::milliseconds(distrib(gen));
}

RaftNode::~RaftNode() {
    Stop();
}

void RaftNode::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    running_ = true;
    ResetElectionTimeout();
    election_thread_ = std::thread(&RaftNode::RunElectionTimer, this);
    heartbeat_thread_ = std::thread(&RaftNode::RunHeartbeatTimer, this);
    apply_thread_ = std::thread(&RaftNode::RunApplyLoop, this);
}

void RaftNode::Stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_) return;
        running_ = false;
    }
    if (election_thread_.joinable()) {
        election_thread_.join();
    }
    if (heartbeat_thread_.joinable()) {
        heartbeat_thread_.join();
    }
    if (apply_thread_.joinable()) {
        apply_thread_.join();
    }
}

// Client proposes a state change (write request)
bool RaftNode::Propose(const std::string& command) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_ != NodeState::Leader) {
        return false; 
    }
    
    std::cout << "[Node " << id_ << " - LEADER] Client proposed: " << command << " in Term " << current_term_ << std::endl;
    log_.push_back({current_term_, command});
    Persist(); // Save the log change!
    
    ReplicateLogs();
    return true;
}

// Client reads a state value (Read Index Optimization)
std::optional<std::string> RaftNode::Read(const std::string& key) {
    int term = 0;
    int readIndex = 0;
    int votes_needed = 0;
    
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_ != NodeState::Leader) {
            return std::nullopt; // Only leaders serve reads
        }
        term = current_term_;
        readIndex = commit_index_;
        votes_needed = static_cast<int>(peers_.size() + 1) / 2 + 1;
    }

    // 1. Quorum verification of leadership: send heartbeats during the read
    auto confirmations = std::make_shared<std::atomic<int>>(1); // Count self
    auto mtx = std::make_shared<std::mutex>();
    auto cv = std::make_shared<std::condition_variable>();
    auto done = std::make_shared<bool>(false);

    for (int peer : peers_) {
        int prevLogIndex = 0;
        int prevLogTerm = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            // Stale check
            if (state_ != NodeState::Leader || current_term_ != term) {
                return std::nullopt;
            }
            prevLogIndex = next_index_[peer] - 1;
            prevLogTerm = log_[prevLogIndex].term;
        }

        std::thread([this, peer, term, prevLogIndex, prevLogTerm, readIndex, confirmations, votes_needed, mtx, cv, done]() {
            AppendEntriesArgs args;
            args.term = term;
            args.leaderId = id_;
            args.prevLogIndex = prevLogIndex;
            args.prevLogTerm = prevLogTerm;
            args.entries = {}; // Empty heartbeat
            args.leaderCommit = readIndex;

            auto reply = router_->SendAppendEntries(id_, peer, args);
            if (reply.has_value() && reply->success) {
                std::lock_guard<std::mutex> lock(*mtx);
                (*confirmations)++;
                if (*confirmations >= votes_needed) {
                    *done = true;
                    cv->notify_all();
                }
            }
        }).detach();
    }

    // Block waiting for quorum confirmations (with a 200ms timeout)
    std::unique_lock<std::mutex> ulock(*mtx);
    cv->wait_for(ulock, std::chrono::milliseconds(200), [done]() { return *done; });

    if (!*done) {
        std::cout << "[Node " << id_ << " - LEADER] Read Index failed: Heartbeat quorum timeout!" << std::endl;
        return std::nullopt; // Failed to confirm leadership in time
    }

    // 2. Wait until our local State Machine has caught up to the readIndex
    while (true) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            // Stale check: if we were demoted during the wait, abort
            if (state_ != NodeState::Leader || current_term_ != term) {
                return std::nullopt;
            }
            if (last_applied_ >= readIndex) {
                auto it = state_machine_.find(key);
                if (it != state_machine_.end()) {
                    return it->second;
                }
                return ""; // Key not found
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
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
    state_ = NodeState::Follower;
    current_term_ = term;
    voted_for_ = -1;
    Persist(); 
    std::cout << "[Node " << id_ << "] Transformed to Follower, Term: " << current_term_ << std::endl;
}

void RaftNode::TransitionToCandidate() {
    state_ = NodeState::Candidate;
    current_term_++;
    voted_for_ = id_; 
    Persist(); 
    ResetElectionTimeout();
    std::cout << "[Node " << id_ << "] Transformed to Candidate, Term: " << current_term_ << std::endl;
}

void RaftNode::TransitionToLeader() {
    state_ = NodeState::Leader;
    std::cout << "[Node " << id_ << "] Transformed to LEADER, Term: " << current_term_ << std::endl;
    
    for (int peer : peers_) {
        next_index_[peer] = static_cast<int>(log_.size());
        match_index_[peer] = 0;
    }
}

void RaftNode::ResetElectionTimeout() {
    last_heartbeat_time_ = std::chrono::steady_clock::now();
}

void RaftNode::RunElectionTimer() {
    while (true) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_) {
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

    auto votes_received = std::make_shared<int>(1);
    auto votes_needed = static_cast<int>(peers_.size() + 1) / 2 + 1;

    for (int peer : peers_) {
        std::thread([this, peer, term, candidateId, lastLogIndex, lastLogTerm, votes_received, votes_needed]() {
            RequestVoteArgs args;
            args.term = term;
            args.candidateId = candidateId;
            args.lastLogIndex = lastLogIndex;
            args.lastLogTerm = lastLogTerm;

            auto reply = router_->SendRequestVote(candidateId, peer, args);
            if (reply.has_value()) {
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ == NodeState::Candidate && current_term_ == term) {
                    if (reply->term > current_term_) {
                        TransitionToFollower(reply->term);
                        return;
                    }
                    if (reply->voteGranted) {
                        (*votes_received)++;
                        if (*votes_received >= votes_needed) {
                            TransitionToLeader();
                            SendHeartbeats();
                        }
                    }
                }
            }
        }).detach();
    }
}

void RaftNode::RunHeartbeatTimer() {
    while (true) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_) {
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

        std::thread([this, peer, term, leaderId, prevLogIndex, prevLogTerm, entries, commitIndex]() {
            AppendEntriesArgs args;
            args.term = term;
            args.leaderId = leaderId;
            args.prevLogIndex = prevLogIndex;
            args.prevLogTerm = prevLogTerm;
            args.entries = entries;
            args.leaderCommit = commitIndex;

            auto reply = router_->SendAppendEntries(leaderId, peer, args);
            if (reply.has_value()) {
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ == NodeState::Leader && current_term_ == term) {
                    if (reply->term > current_term_) {
                        TransitionToFollower(reply->term);
                        return;
                    }
                    if (reply->success) {
                        next_index_[peer] = reply->matchIndex + 1;
                        match_index_[peer] = reply->matchIndex;
                        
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
                        if (next_index_[peer] > 1) {
                            next_index_[peer]--;
                        }
                    }
                }
            }
        }).detach();
    }
}

void RaftNode::RunApplyLoop() {
    while (true) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_) {
                break;
            }
            
            while (commit_index_ > last_applied_) {
                last_applied_++;
                const auto& cmd = log_[last_applied_].command;
                
                if (cmd.rfind("SET ", 0) == 0) {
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
    std::string filename = "node_" + std::to_string(id_) + "_state.txt";
    std::ofstream out(filename, std::ios::trunc);
    if (out.is_open()) {
        out << current_term_ << " " << voted_for_ << "\n";
        out << (log_.size() - 1) << "\n";
        for (size_t i = 1; i < log_.size(); ++i) {
            out << log_[i].term << " " << log_[i].command << "\n";
        }
        out.close();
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
    dispatcher_->Submit(std::make_unique<RequestVoteCommand>(this, args, std::move(promise)));
    return future.get();
}

AppendEntriesReply RaftNode::HandleAppendEntries(const AppendEntriesArgs& args) {
    std::promise<AppendEntriesReply> promise;
    std::future<AppendEntriesReply> future = promise.get_future();
    if (args.entries.empty()) {
        dispatcher_->Submit(std::make_unique<HeartbeatCommand>(this, args, std::move(promise)));
    } else {
        dispatcher_->Submit(std::make_unique<AppendEntriesCommand>(this, args, std::move(promise)));
    }
    return future.get();
}

// --- Internal RPC processing ---
RequestVoteReply RaftNode::ProcessRequestVote(const RequestVoteArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    RequestVoteReply reply;
    reply.voteGranted = false;

    if (args.term < current_term_) {
        reply.term = current_term_;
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
    return reply;
}

AppendEntriesReply RaftNode::ProcessAppendEntries(const AppendEntriesArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    AppendEntriesReply reply;
    reply.success = false;

    if (args.term < current_term_) {
        reply.term = current_term_;
        reply.matchIndex = static_cast<int>(log_.size()) - 1;
        return reply;
    }

    if (args.term > current_term_ || state_ != NodeState::Follower) {
        TransitionToFollower(args.term);
    }
    ResetElectionTimeout();

    if (args.prevLogIndex >= static_cast<int>(log_.size())) {
        reply.term = current_term_;
        reply.matchIndex = static_cast<int>(log_.size()) - 1;
        return reply;
    }

    if (log_[args.prevLogIndex].term != args.prevLogTerm) {
        reply.term = current_term_;
        reply.matchIndex = args.prevLogIndex - 1; 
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
    return reply;
}

} //namespace raft