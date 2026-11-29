// Fixed-capacity, allocation-free exports. File descriptors are opened at startup.
#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <exception>
#include <time.h>
#include <typeinfo>
#include <unistd.h>

#include "storage/disk/metadata_engine.h"

namespace bustub {
class FixedDiagnosticWriter {
 public:
  static constexpr size_t CAPACITY = 16384;
  static constexpr size_t STRING_LIMIT = 512;
  void Clear() noexcept { size_ = 0; truncated_ = false; overflow_ = false; }
  void Literal(const char *text) noexcept {
    for (; *text; ++text) Put(*text);
  }
  void String(const char *text) noexcept {
    Put('"');
    size_t n = 0;
    for (; n < STRING_LIMIT && text[n]; ++n) {
      const unsigned char c = text[n];
      if (c == '"' || c == '\\') { Put('\\'); Put(static_cast<char>(c)); }
      else if (c < 32 || c >= 128) {
        // Byte-preserving ASCII JSON, including invalid UTF-8 exception text.
        Literal("\\u00");
        Put("0123456789abcdef"[c >> 4]); Put("0123456789abcdef"[c & 15]);
      } else Put(static_cast<char>(c));
    }
    if (n == STRING_LIMIT && text[n]) truncated_ = true;
    Put('"');
  }
  void Number(uint64_t number) noexcept {
    const auto result = std::to_chars(bytes_.data() + size_, bytes_.data() + bytes_.size(), number);
    if (result.ec == std::errc{}) size_ = static_cast<size_t>(result.ptr - bytes_.data());
    else overflow_ = true;
  }
  auto Truncated() const noexcept -> bool { return truncated_; }
  auto Write(int fd) noexcept -> int {
    // One bounded write; a failure/short write never changes the runtime error.
    if (overflow_) {
      constexpr char failed[] = "{\"diagnostic_export_error\":\"capacity_exceeded\"}\n";
      static_cast<void>(::write(fd, failed, sizeof(failed) - 1));
      return ENOBUFS;
    }
    const auto result = ::write(fd, bytes_.data(), size_);
    return result < 0 ? errno : (static_cast<size_t>(result) == size_ ? 0 : EIO);
  }
  auto Data() const noexcept -> const char * { return bytes_.data(); }
  auto Size() const noexcept -> size_t { return size_; }

 private:
  void Put(char c) noexcept {
    if (size_ < bytes_.size()) bytes_[size_++] = c;
    else overflow_ = true;
  }
  std::array<char, CAPACITY> bytes_{};
  size_t size_{0};
  bool truncated_{false}, overflow_{false};
};

inline auto DiagnosticMonotonicNs() noexcept -> uint64_t {
  timespec value{};
  clock_gettime(CLOCK_MONOTONIC, &value);
  return static_cast<uint64_t>(value.tv_sec) * 1000000000ULL + value.tv_nsec;
}

class NodeFatalDiagnostic {
 public:
  void Record(int fd, uint64_t node, uint64_t term, uint64_t commit, uint64_t apply, uint64_t published,
              const char *boundary, const std::exception *error, const char *operation = "unknown",
              const char *snapshot_phase = "none", uint64_t snapshot_index = 0,
              const char *checkpoint_phase = "none", uint64_t checkpoint_index = 0) noexcept {
    if (fd < 0 || recorded_) return;
    recorded_ = true;  // Lifetime quota, including after runtime pointer replacement.
    const auto saved_errno = errno;
    timespec realtime{};
    clock_gettime(CLOCK_REALTIME, &realtime);
    auto &out = output_;
    out.Literal("{\"node\":"); out.Number(node);
    out.Literal(",\"realtime_ns\":"); out.Number(static_cast<uint64_t>(realtime.tv_sec) * 1000000000ULL + realtime.tv_nsec);
    out.Literal(",\"monotonic_ns\":"); out.Number(DiagnosticMonotonicNs());
    out.Literal(",\"observation_boundary\":"); out.String(boundary);
    out.Literal(",\"operation\":"); out.String(operation);
    out.Literal(",\"snapshot_phase\":"); out.String(snapshot_phase);
    out.Literal(",\"snapshot_index\":"); out.Number(snapshot_index);
    out.Literal(",\"checkpoint_phase\":"); out.String(checkpoint_phase);
    out.Literal(",\"checkpoint_index\":"); out.Number(checkpoint_index);
    out.Literal(",\"entry_index\":null,\"entry_term\":null");
    out.Literal(",\"term\":"); out.Number(term);
    out.Literal(",\"commit\":"); out.Number(commit);
    out.Literal(",\"apply\":"); out.Number(apply);
    out.Literal(",\"published\":"); out.Number(published);
    out.Literal(",\"exception_type\":"); out.String(error ? typeid(*error).name() : "non_std_exception");
    out.Literal(",\"message\":"); out.String(error ? error->what() : "unknown");
    out.Literal(",\"metadata\":");
    const auto *busy = dynamic_cast<const MetadataCommitBusy *>(error);
    if (busy && busy->ImagePressure().origin_ != MetadataImageOrigin::Unknown) {
      const auto &p = busy->ImagePressure();
      out.Literal("{\"origin\":");
      out.String(p.origin_ == MetadataImageOrigin::PreserveOld ? "preserve_old" :
                 (p.origin_ == MetadataImageOrigin::ColdRead ? "cold_read" : "create"));
      out.Literal(",\"admission\":"); out.String(p.byte_budget_ ? "byte_budget" : "page_limit");
      out.Literal(",\"live\":"); out.Number(p.live_);
      out.Literal(",\"limit\":"); out.Number(p.limit_);
      out.Literal(",\"event\":"); out.Number(p.event_);
      out.Literal(",\"pending\":"); if (p.ownership_sampled_) out.Number(p.pending_); else out.Literal("null");
      out.Literal(",\"other_nonreloadable\":"); if (p.ownership_sampled_) out.Number(p.other_nonreloadable_); else out.Literal("null");
      out.Literal(",\"shared_reloadable\":"); if (p.ownership_sampled_) out.Number(p.shared_reloadable_); else out.Literal("null");
      out.Literal(",\"sole_reloadable\":"); if (p.ownership_sampled_) out.Number(p.sole_reloadable_); else out.Literal("null");
      out.Literal("},\"metadata_post_hoc_sampled\":");
      out.Literal(p.ownership_sampled_ ? "true" : "false");
      out.Literal(",\"metadata_reclaim\":");
      if (p.reclaim_stop_ != MetadataReclaimStop::None) {
        out.Literal("{\"borrowed_skipped\":"); out.Number(p.reclaim_borrowed_skipped_);
        out.Literal(",\"nonreloadable_skipped\":"); out.Number(p.reclaim_nonreloadable_skipped_);
        out.Literal(",\"tries\":"); out.Number(p.reclaim_tries_);
        out.Literal(",\"stop\":");
        out.String(p.reclaim_stop_ == MetadataReclaimStop::NoCandidate ? "no_candidate" : "scan_limit");
        out.Literal("}");
      } else {
        out.Literal("null");
      }
    } else {
      out.Literal("null,\"metadata_post_hoc_sampled\":false,\"metadata_reclaim\":null");
    }
    out.Literal(",\"truncated\":"); out.Literal(out.Truncated() ? "true" : "false"); out.Literal("}\n");
    ready_.store(true, std::memory_order_release);
    errno = saved_errno;
  }
  // One export by the main/lifecycle owner, never while holding the Raft mutex.
  // Capture is immutable before the release/acquire publication.
  auto Flush(int fd) noexcept -> int {
    if (!ready_.load(std::memory_order_acquire) || exported_) return 0;
    exported_ = true;
    const auto saved_errno = errno;
    io_error_ = output_.Write(fd);
    errno = saved_errno;
    return io_error_;
  }
  auto Recorded() const noexcept -> bool { return ready_.load(std::memory_order_acquire); }
  auto IOError() const noexcept -> int { return io_error_; }

 private:
  // Largest export has two bounded, escaped strings plus literals and 16 integers.
  static_assert(FixedDiagnosticWriter::CAPACITY > 24 * FixedDiagnosticWriter::STRING_LIMIT + 1024);
  FixedDiagnosticWriter output_;
  bool recorded_{false};
  std::atomic<bool> ready_{false};
  bool exported_{false};
  int io_error_{0};
};
}  // namespace bustub
