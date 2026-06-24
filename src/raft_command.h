// Design Pattern: Command
#pragma once

#include "common.h"
#include <future>

namespace raft {

class RaftNode;

// Abstract base command class
class RaftCommand {
public:
    virtual ~RaftCommand() = default;
    virtual void execute() = 0;
};

// RequestVote Command
class RequestVoteCommand : public RaftCommand {
public:
    RequestVoteCommand(RaftNode* receiver, const RequestVoteArgs& args, std::promise<RequestVoteReply>&& promise)
        : receiver_(receiver), args_(args), promise_(std::move(promise)) {}

    void execute() override;

private:
    RaftNode* receiver_;
    RequestVoteArgs args_;
    std::promise<RequestVoteReply> promise_;
};

// AppendEntries Command (Log replication)
class AppendEntriesCommand : public RaftCommand {
public:
    AppendEntriesCommand(RaftNode* receiver, const AppendEntriesArgs& args, std::promise<AppendEntriesReply>&& promise)
        : receiver_(receiver), args_(args), promise_(std::move(promise)) {}

    void execute() override;

private:
    RaftNode* receiver_;
    AppendEntriesArgs args_;
    std::promise<AppendEntriesReply> promise_;
};

// Heartbeat Command
class HeartbeatCommand : public RaftCommand {
public:
    HeartbeatCommand(RaftNode* receiver, const AppendEntriesArgs& args, std::promise<AppendEntriesReply>&& promise)
        : receiver_(receiver), args_(args), promise_(std::move(promise)) {}

    void execute() override;

private:
    RaftNode* receiver_;
    AppendEntriesArgs args_;
    std::promise<AppendEntriesReply> promise_;
};

} // namespace raft