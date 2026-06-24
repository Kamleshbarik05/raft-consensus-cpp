// Design Pattern: Command
#pragma once

#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <vector>
#include <memory>
#include "raft_command.h"

namespace raft {

class CommandDispatcher {
public:
    CommandDispatcher(size_t num_threads = 1) : stop_(false) {
        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back(&CommandDispatcher::WorkerThread, this);
        }
    }

    ~CommandDispatcher() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
        }
        cv_.notify_all();
        for (std::thread& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

    void Submit(std::unique_ptr<RaftCommand> cmd) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            queue_.push(std::move(cmd));
        }
        cv_.notify_one();
    }

private:
    void WorkerThread() {
        while (true) {
            std::unique_ptr<RaftCommand> cmd;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this]() { return stop_ || !queue_.empty(); });
                if (stop_ && queue_.empty()) {
                    return;
                }
                cmd = std::move(queue_.front());
                queue_.pop();
            }
            if (cmd) {
                cmd->execute();
            }
        }
    }

    std::queue<std::unique_ptr<RaftCommand>> queue_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::thread> workers_;
    bool stop_;
};

} // namespace raft