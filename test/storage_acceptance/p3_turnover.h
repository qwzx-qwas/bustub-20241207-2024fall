#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <string_view>

#include <unistd.h>

#include "distributed/p3_diagnostic_selection.h"

namespace p3_diagnostic {

// The timing source is passed explicitly so window boundaries and no-progress
// cases can be exercised without waiting or using a production fault hook.
class Turnover {
 public:
  static constexpr uint64_t SEC = 1000000000;
  explicit Turnover(int fd, bustub::P3DiagnosticSelection *selection = nullptr) : fd_(fd), selection_(selection) {}

  void Active(uint64_t now) noexcept {
    if (next_ == 0) {
      next_ = now + 20 * SEC;
      baseline_next_ = now + 30 * SEC;
      whole_ = true;
    }
    Tick(now);
    active_ = true;
  }

  void Idle(uint64_t now) noexcept {
    Tick(now);
    active_ = false;
    whole_ = false;
    baseline_whole_ = false;
    flight_ = {};
    streak_ = {};
  }

  void Accept(uint64_t now, uint64_t request, uint64_t correlation) noexcept {
    Tick(now);
    if (!active_ || sent_) {
      return;
    }
    if (flight_.request == 0) {
      flight_ = {request, now, 0, 0, correlation, "accepted"};
    } else if (flight_.request == request) {
      flight_.correlation = correlation;
      flight_.stage = "retry_accepted";
    }
    accepted_ = now;
  }

  void Dequeue(uint64_t now, uint64_t correlation) noexcept {
    if (flight_.correlation == correlation) {
      Tick(now);
      if (!sent_) {
        flight_.queue_ns += now - accepted_;
        flight_.stage = "bridge_dequeued";
      }
    }
  }

  void Return(uint64_t now, uint64_t correlation, bool reply) noexcept {
    if (flight_.correlation == correlation) {
      Tick(now);
      if (!sent_) {
        flight_.stage = reply ? "client_reply_received" : "client_attempt_error";
        if (reply) {
          flight_.reply = now;
        }
      }
    }
  }

  void Confirm(uint64_t now, uint64_t request, uint64_t logical_ns, uint64_t correlation = 0,
               uint64_t node = 0, uint64_t index = 0, uint64_t term = 0) noexcept {
    Tick(now);
    if (sent_ || flight_.request != request || !active_) {
      return;
    }
    const bool winning_attempt = correlation != 0 && correlation == flight_.correlation;
    const Sample sample{request, logical_ns, flight_.queue_ns, flight_.reply, flight_.correlation,
                        "logical_write_confirmed",
                        {request, winning_attempt ? node : 0, winning_attempt ? index : 0, winning_attempt ? term : 0}};
    flight_ = {};
    const bool normal = sample.duration < SEC && normal_n_ < normal_.size();
    if (normal) {
      normal_[normal_n_++] = sample;
    }
    auto &window = current_;
    ++window.confirmed;
    ++baseline_count_;
    ++window.latency[std::min(sample.duration / BUCKET, static_cast<uint64_t>(window.latency.size() - 1))];
    window.queue_ns += sample.queue_ns;
    window.replies += sample.reply != 0;
    if (normal) {
      return;
    }
    auto slot = std::min_element(slow_.begin(), slow_.end(), [this](const Slow &a, const Slow &b) {
      return Weight(a) < Weight(b);
    });
    if (sample.duration >= Weight(*slot)) {
      *slot = {serial_, sample};
    }
  }

  void Tick(uint64_t now) noexcept {
    if (sent_ || next_ == 0) {
      return;
    }
    if (active_ && flight_.request != 0 && now - flight_.start >= 5 * SEC) {
      Dump("in_flight_5s", now);
      return;
    }
    while (!sent_ && now >= std::min(next_, baseline_next_)) {
      if (baseline_next_ <= next_) {
        if (baseline_whole_) {
          baseline_[baseline_n_++] = baseline_count_;
        }
        if (baseline_n_ == baseline_.size()) {
          std::sort(baseline_.begin(), baseline_.end());
          baseline_twice_ = baseline_[2] + baseline_[3];
          baseline_frozen_ = baseline_next_;
          baseline_next_ = UINT64_MAX;
        } else {
          baseline_next_ += 20 * SEC;
        }
        baseline_whole_ = active_;
        baseline_count_ = 0;
      } else {
        const auto end = next_;
        next_ += 20 * SEC;
        if (whole_) {
          CloseWindow(end);
        } else {
          streak_ = {};
        }
        ++serial_;
        whole_ = active_;
        current_ = {};
      }
    }
  }

 private:
  static constexpr uint64_t BUCKET = SEC / 20;
  static constexpr size_t WINDOWS = 8;
  struct Sample {
    uint64_t request{0};
    uint64_t duration{0};
    uint64_t queue_ns{0};
    uint64_t reply{0};
    uint64_t correlation{0};
    const char *stage{nullptr};
    bustub::P3DiagnosticRequest confirmed{};
  };
  struct Flight {
    uint64_t request{0};
    uint64_t start{0};
    uint64_t queue_ns{0};
    uint64_t reply{0};
    uint64_t correlation{0};
    const char *stage{nullptr};
  };
  struct Slow {
    uint64_t serial{0};
    Sample sample{};
  };
  struct Window {
    uint64_t confirmed{0};
    uint64_t queue_ns{0};
    uint64_t replies{0};
    // Dedicated exact 1s cut: indices [0,19] are all <1s.
    std::array<uint64_t, 101> latency{};
  };
  struct Summary {
    uint64_t end{0};
    uint64_t confirmed{0};
    uint64_t p99_floor_ns{0};
    uint64_t queue_ns{0};
    uint64_t replies{0};
  };

  auto Weight(const Slow &slot) const noexcept -> uint64_t {
    return serial_ - slot.serial <= 2 ? slot.sample.duration : 0;
  }

  void CloseWindow(uint64_t end) noexcept {
    const auto count = current_.confirmed;
    const auto rank = count - count / 100;  // ceil(0.99 * count)
    uint64_t n = 0;
    size_t bucket = 0;
    while (bucket + 1 < current_.latency.size() && n + current_.latency[bucket] < rank) {
      n += current_.latency[bucket++];
    }
    windows_[window_count_++ % WINDOWS] = {end, count, bucket * BUCKET, current_.queue_ns, current_.replies};
    const bool latency = count >= 100 && bucket >= SEC / BUCKET;
    const bool absolute = count < 100;  // 20s * 5 writes/s, strict.
    const bool relative = baseline_frozen_ != 0 && end - 20 * SEC >= baseline_frozen_ &&
                          4 * count < baseline_twice_;
    streak_[0] = relative ? streak_[0] + 1 : 0;
    streak_[1] = latency ? streak_[1] + 1 : 0;
    streak_[2] = absolute ? streak_[2] + 1 : 0;
    if (streak_[0] == 2 || streak_[1] == 2 || streak_[2] == 2) {
      Dump(streak_[0] == 2 ? "relative_throughput" : streak_[1] == 2 ? "p99_1s" : "absolute_throughput", end);
    }
  }

  void Put(std::string_view value) noexcept {
    if (value.size() > output_.size() - used_) {
      overflow_ = true;
      return;
    }
    std::copy(value.begin(), value.end(), output_.data() + used_);
    used_ += value.size();
  }

  void Num(uint64_t value) noexcept {
    const auto result = std::to_chars(output_.data() + used_, output_.data() + output_.size(), value);
    if (result.ec != std::errc{}) {
      overflow_ = true;
      return;
    }
    used_ = result.ptr - output_.data();
  }

  void ExportSample(const Sample &sample) noexcept {
    Put("{\"request_id\":");
    Num(sample.request);
    Put(",\"duration_ns\":");
    Num(sample.duration);
    Put(",\"bridge_queue_ns\":");
    Num(sample.queue_ns);
    Put(",\"client_reply_observed_ns\":");
    sample.reply == 0 ? Put("null") : Num(sample.reply);
    Put(",\"last_attempt_correlation\":");
    Num(sample.correlation);
    Put(",\"exact_server_attempt\":");
    if (sample.confirmed.index_ == 0) {
      Put("null");
    } else {
      Put("{\"node\":");
      Num(sample.confirmed.node_);
      Put(",\"entry_index\":");
      Num(sample.confirmed.index_);
      Put(",\"entry_term\":");
      Num(sample.confirmed.term_);
      Put("}");
    }
    Put(",\"last_stage\":\"");
    Put(sample.stage);
    Put("\"}");
  }

  void Dump(std::string_view reason, uint64_t now) noexcept {
    sent_ = true;
    Put("{\"trigger\":\"");
    Put(reason);
    Put("\",\"client_id\":");
    Num(bustub::P3DiagnosticSelection::CLIENT);
    Put(",\"observed_ns\":");
    Num(now);
    Put(",\"baseline_twice_completed_per_20s\":");
    baseline_n_ == baseline_.size() ? Num(baseline_twice_) : Put("null");
    Put(",\"local_log_persistence\":null,\"quorum_wait\":null,\"apply_publication\":null,"
        "\"writeback_backlog\":null,\"snapshot_phase\":null,\"windows\":[");
    const auto begin = window_count_ > WINDOWS ? window_count_ - WINDOWS : 0;
    for (auto i = begin; i < window_count_; ++i) {
      const auto &w = windows_[i % WINDOWS];
      Put(i == begin ? "{\"end_ns\":" : ",{\"end_ns\":");
      Num(w.end);
      Put(",\"confirmed\":");
      Num(w.confirmed);
      Put(",\"p99_lower_bound_ns\":");
      w.confirmed == 0 ? Put("null") : Num(w.p99_floor_ns);
      Put(",\"bridge_queue_total_ns\":");
      Num(w.queue_ns);
      Put(",\"client_replies\":");
      Num(w.replies);
      Put("}");
    }
    Put("],\"active_window_confirmed_so_far\":");
    Num(current_.confirmed);
    Put(",\"normal\":[");
    for (size_t i = 0; i < normal_n_; ++i) {
      if (i != 0) {
        Put(",");
      }
      ExportSample(normal_[i]);
    }
    Put("],\"slow\":[");
    bool comma = false;
    for (const auto &slot : slow_) {
      if (Weight(slot) != 0) {
        if (comma) {
          Put(",");
        }
        ExportSample(slot.sample);
        comma = true;
      }
    }
    Put("],\"in_flight\":");
    if (flight_.request == 0) {
      Put("null");
    } else {
      ExportSample({flight_.request, now - flight_.start, flight_.queue_ns, flight_.reply, flight_.correlation,
                    flight_.stage});
    }
    if (selection_ != nullptr) {
      selection_->client_ = bustub::P3DiagnosticSelection::CLIENT;
      for (size_t i = 0; i < normal_n_; ++i) {
        selection_->normal_[i] = normal_[i].confirmed;
      }
      for (size_t i = 0; i < slow_.size(); ++i) {
        selection_->slow_[i] = Weight(slow_[i]) == 0 ? bustub::P3DiagnosticRequest{} : slow_[i].sample.confirmed;
      }
      selection_->in_flight_ = flight_.request;
      selection_->Publish();
    }
    Put("}\n");
    // Even a wholly failed export cannot re-arm capture. On a capacity erro
    // emit a valid error record rather than a misleading, partial JSON object.
    constexpr std::string_view truncated = "{\"error\":\"diagnostic_buffer_exhausted\"}\n";
    const auto *data = overflow_ ? truncated.data() : output_.data();
    const size_t size = overflow_ ? truncated.size() : used_;
    const auto written = ::write(fd_, data, size);
    if (written < 0 || static_cast<size_t>(written) != size) {
      constexpr char failed[] = "P3_TURNOVER_DIAGNOSTIC_EXPORT_FAILED\n";
      static_cast<void>(::write(STDERR_FILENO, failed, sizeof(failed) - 1));
    }  // The single bounded attempt is not retried.
  }

  const int fd_;
  bustub::P3DiagnosticSelection *const selection_;
  bool active_{false};
  bool whole_{false};
  bool sent_{false};
  uint64_t next_{0};
  uint64_t baseline_next_{0};
  uint64_t baseline_frozen_{0};
  uint64_t baseline_count_{0};
  bool baseline_whole_{false};
  uint64_t serial_{0};
  uint64_t accepted_{0};
  Flight flight_{};
  Window current_{};
  std::array<Summary, WINDOWS> windows_{};
  size_t window_count_{0};
  std::array<uint64_t, 6> baseline_{};
  size_t baseline_n_{0};
  uint64_t baseline_twice_{0};
  std::array<unsigned, 3> streak_{};
  std::array<Sample, bustub::P3DiagnosticSelection::NORMAL> normal_{};
  size_t normal_n_{0};
  std::array<Slow, bustub::P3DiagnosticSelection::SLOW> slow_{};
  std::array<char, 8192> output_{};
  size_t used_{0};
  bool overflow_{false};
};

}  // namespace p3_diagnostic
