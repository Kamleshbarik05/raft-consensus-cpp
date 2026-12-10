#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace raft {

enum class BreakerState {
    Closed,
    Open,
    HalfOpen
};

enum class BreakerDecision {
    Allowed,
    ProbeHalfOpen,
    Rejected
};

class PeerCircuitBreaker {
public:
    explicit PeerCircuitBreaker(size_t failure_threshold = 3,
                                std::chrono::milliseconds cooldown = std::chrono::milliseconds(250))
        : failure_threshold_(failure_threshold),
          cooldown_(cooldown) {}

    void Configure(size_t failure_threshold, std::chrono::milliseconds cooldown) {
        std::lock_guard<std::mutex> lock(mutex_);
        failure_threshold_ = failure_threshold;
        cooldown_ = cooldown;
    }

    BreakerDecision AllowRequest() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_ == BreakerState::Closed) {
            return BreakerDecision::Allowed;
        }
        if (state_ == BreakerState::Open) {
            auto now = std::chrono::steady_clock::now();
            if (now - opened_at_ >= cooldown_) {
                state_ = BreakerState::HalfOpen;
                probe_in_flight_ = true;
                return BreakerDecision::ProbeHalfOpen;
            }
            rejected_count_++;
            return BreakerDecision::Rejected;
        }
        // HalfOpen: allow only one probe at a time.
        if (!probe_in_flight_) {
            probe_in_flight_ = true;
            return BreakerDecision::ProbeHalfOpen;
        }
        rejected_count_++;
        return BreakerDecision::Rejected;
    }

    void RecordSuccess() {
        std::lock_guard<std::mutex> lock(mutex_);
        state_ = BreakerState::Closed;
        consecutive_failures_ = 0;
        probe_in_flight_ = false;
    }

    void RecordFailure() {
        std::lock_guard<std::mutex> lock(mutex_);
        probe_in_flight_ = false;
        consecutive_failures_++;
        if (state_ == BreakerState::HalfOpen || consecutive_failures_ >= failure_threshold_) {
            if (state_ != BreakerState::Open) {
                trip_count_++;
            }
            state_ = BreakerState::Open;
            opened_at_ = std::chrono::steady_clock::now();
        }
    }

    void CancelProbe() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_ == BreakerState::HalfOpen) {
            probe_in_flight_ = false;
            state_ = BreakerState::Open;
        }
    }

    void Reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        state_ = BreakerState::Closed;
        consecutive_failures_ = 0;
        probe_in_flight_ = false;
    }

    BreakerState GetState() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return state_;
    }

    size_t GetConsecutiveFailures() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return consecutive_failures_;
    }

    uint64_t GetRejectedCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return rejected_count_;
    }

    uint64_t GetTripCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return trip_count_;
    }

private:
    mutable std::mutex mutex_;
    size_t failure_threshold_;
    std::chrono::milliseconds cooldown_;
    BreakerState state_ = BreakerState::Closed;
    size_t consecutive_failures_ = 0;
    bool probe_in_flight_ = false;
    std::chrono::steady_clock::time_point opened_at_{};
    uint64_t rejected_count_ = 0;
    uint64_t trip_count_ = 0;
};

} // namespace raft
