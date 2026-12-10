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
    explicit CommandDispatcher(size_t num_threads = 1)
        : num_threads_(num_threads > 0 ? num_threads : 1), stop_(false) {
        Start();
    }

    ~CommandDispatcher() {
        Stop();
    }

    void Start() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!workers_.empty()) {
            return;
        }
        stop_ = false;
        for (size_t i = 0; i < num_threads_; ++i) {
            workers_.emplace_back(&CommandDispatcher::WorkerThread, this);
        }
    }

    void Stop() {
        std::vector<std::thread> to_join;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
            to_join.swap(workers_);
        }
        cv_.notify_all();
        for (std::thread& worker : to_join) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

    bool Submit(std::unique_ptr<RaftCommand> cmd) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stop_) {
                return false;
            }
            queue_.push(std::move(cmd));
        }
        cv_.notify_one();
        return true;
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

    size_t num_threads_;
    std::queue<std::unique_ptr<RaftCommand>> queue_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::thread> workers_;
    bool stop_;
};

} // namespace raft
