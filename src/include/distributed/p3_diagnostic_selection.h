#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace bustub {

// Single-writer, write-once selection shared by the local qualification bridge
// and its owned nodes. Linux/GCC process-shared, lock-free aligned word.
struct P3DiagnosticRequest {
  uint64_t request_;
  uint64_t node_;
  uint64_t index_;
  uint64_t term_;
};

struct P3DiagnosticSelection {
  static constexpr uint64_t CLIENT = 100;
  static constexpr std::size_t NORMAL = 4;
  static constexpr std::size_t SLOW = 8;
  alignas(uint64_t) uint64_t ready_;
  uint64_t client_;
  std::array<P3DiagnosticRequest, NORMAL> normal_;
  std::array<P3DiagnosticRequest, SLOW> slow_;
  uint64_t in_flight_;

  void Publish() noexcept { __atomic_store_n(&ready_, uint64_t{1}, __ATOMIC_RELEASE); }
  auto Ready() const noexcept -> bool { return __atomic_load_n(&ready_, __ATOMIC_ACQUIRE) != 0; }

};

static_assert(__atomic_always_lock_free(sizeof(uint64_t), nullptr));
static_assert(sizeof(P3DiagnosticSelection) <= 4096);

}  // namespace bustub
