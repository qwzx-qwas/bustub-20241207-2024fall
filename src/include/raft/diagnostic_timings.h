// Bounded opt-in worker observations. No storage access during selection.
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <time.h>

namespace bustub {

struct RaftApiTiming {
  uint64_t first_{0}, last_{0}, term_{0}, begin_{0}, end_{0};
};

struct RaftEntryTimings {
  RaftApiTiming append_, apply_;
};

class RaftDiagnosticTimings {
 public:
  enum class Api { Append, Apply };
  static constexpr size_t CAPACITY = 256;

  auto Begin(Api api, uint64_t first, uint64_t last, uint64_t term) -> size_t {
    std::lock_guard lock(mutex_);
    auto &ring = rings_[static_cast<size_t>(api)];
    const auto slot = ring.next_++;
    ring.items_[slot % CAPACITY] = {first, last, term, Now(), 0};
    return slot;
  }

  void End(Api api, size_t slot) {
    const auto end = Now();
    std::lock_guard lock(mutex_);
    auto &ring = rings_[static_cast<size_t>(api)];
    if (ring.next_ - slot <= CAPACITY) ring.items_[slot % CAPACITY].end_ = end;
  }

  auto CopyRecorded(uint64_t index, uint64_t term) const -> RaftEntryTimings {
    std::lock_guard lock(mutex_);
    return {rings_[0].Find(index, term), rings_[1].Find(index, term)};
  }

 private:
  static auto Now() noexcept -> uint64_t {
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL + ts.tv_nsec;
  }

  struct Ring {
    auto Find(uint64_t index, uint64_t term) const -> RaftApiTiming {
      if (index == 0 || term == 0) return {};
      const auto count = std::min(next_, CAPACITY);
      RaftApiTiming result;
      for (size_t offset = 1; offset <= count; ++offset) {
        const auto &entry = items_[(next_ - offset) % CAPACITY];
        if (entry.term_ == term && entry.first_ <= index && index <= entry.last_) {
          if (result.begin_ != 0) return {};  // Ambiguous repeated call, not a proven interval.
          result = entry;
        }
      }
      return result;
    }

    std::array<RaftApiTiming, CAPACITY> items_{};
    size_t next_{0};
  };
  mutable std::mutex mutex_;
  std::array<Ring, 2> rings_{};
};

}  // namespace bustub
