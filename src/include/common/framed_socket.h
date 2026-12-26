#pragma once

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <limits>
#include <vector>

#include "common/byte_codec.h"
#include "storage/disk/resource_budget.h"

namespace bustub {

// Framing only: protocol admission, execution and retries remain with the caller.
// Uses a reusable dual-index (read_idx_ / write_idx_) linear buffer with readv
// scatter-gather to read header + payload (and coalesced frames) in a single
// syscall without per-frame heap reallocation, while shrinking back after
// oversized frames. One poll turn moves at most 256 KiB so a large frame cannot
// monopolize a loop.
class FramedSocket {
 public:
  enum class Result { Waiting, Ready, Closed };
  static constexpr size_t kBaseBufferBytes = 8192;
  static constexpr size_t kMaxRetainedBufferBytes = 16384;
  static constexpr size_t kReadvExtraBytes = 16384;
  static constexpr size_t kPerTurnBudget = 256 * 1024;

  FramedSocket(int fd, size_t prefix, std::shared_ptr<ResourceAccount> memory)
      : fd_(fd),
        prefix_(prefix),
        memory_(std::move(memory)),
        input_(std::max(kBaseBufferBytes, prefix)),
        last_active_(std::chrono::steady_clock::now()) {
    fcntl(fd_, F_SETFL, fcntl(fd_, F_GETFL, 0) | O_NONBLOCK);
    int enabled = 1;
    setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled));
  }
  ~FramedSocket() { close(fd_); }
  FramedSocket(const FramedSocket &) = delete;
  auto operator=(const FramedSocket &) -> FramedSocket & = delete;
  auto Fd() const -> int { return fd_; }
  auto Input() const -> ByteView { return {input_.data() + read_idx_, expected_size_}; }
  auto Partial() const -> bool { return write_idx_ > read_idx_; }
  auto HasBufferedInput() const -> bool { return write_idx_ > read_idx_; }
  auto BufferCapacity() const -> size_t { return input_.capacity(); }
  auto Started() const -> std::chrono::steady_clock::time_point { return started_; }
  auto LastActive() const -> std::chrono::steady_clock::time_point { return last_active_; }

  template <typename Size>
  auto Receive(Size payload_size, size_t copies) -> Result {
    size_t budget = kPerTurnBudget;
    while (budget > 0) {
      const auto resolved = TryResolveFrame(payload_size, copies);
      if (resolved != Result::Waiting) return resolved;

      if (read_idx_ == write_idx_) {
        read_idx_ = 0;
        write_idx_ = 0;
      } else if (Writable() == 0 || (expected_size_ == 0 && Writable() < prefix_)) {
        Compact();
      }

      const size_t writable = Writable();
      const size_t primary = std::min(budget, writable);
      std::array<std::byte, kReadvExtraBytes> extra{};
      struct iovec iov[2];
      int iovcnt = 1;
      iov[0].iov_base = input_.data() + write_idx_;
      iov[0].iov_len = primary;
      if (expected_size_ == 0 && primary < budget && writable < kReadvExtraBytes) {
        const size_t spare = std::min(budget - primary, extra.size());
        if (spare > 0) {
          iov[1].iov_base = extra.data();
          iov[1].iov_len = spare;
          iovcnt = 2;
        }
      }

      const ssize_t count = readv(fd_, iov, iovcnt);
      if (count > 0) {
        const auto now = std::chrono::steady_clock::now();
        const bool was_empty = (read_idx_ == write_idx_);
        if (was_empty) started_ = now;
        last_active_ = now;

        const auto n = static_cast<size_t>(count);
        if (n <= primary) {
          write_idx_ += n;
        } else {
          write_idx_ += primary;
          const size_t spilled = n - primary;
          if (read_idx_ > 0) Compact();
          if (Writable() < spilled) {
            input_.resize(write_idx_ + spilled);
          }
          std::memcpy(input_.data() + write_idx_, extra.data(), spilled);
          write_idx_ += spilled;
        }
        budget -= n;
        continue;
      }
      if (count < 0 && errno == EINTR) {
        continue;
      }
      if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return Result::Waiting;
      }
      return Result::Closed;
    }
    return TryResolveFrame(payload_size, copies);
  }

  auto Consume() -> ResourceCharge {
    // The handoff retains the decoded request's allowance, not a second body copy.
    read_idx_ += expected_size_;
    expected_size_ = 0;
    last_active_ = std::chrono::steady_clock::now();
    const size_t base_bytes = std::max(kBaseBufferBytes, prefix_);
    if (read_idx_ == write_idx_) {
      read_idx_ = 0;
      write_idx_ = 0;
      if (input_.capacity() > kMaxRetainedBufferBytes) {
        std::vector<std::byte>(base_bytes).swap(input_);
      }
    } else {
      started_ = last_active_;
      const size_t remaining = Readable();
      if (input_.capacity() > kMaxRetainedBufferBytes && remaining <= base_bytes) {
        std::vector<std::byte> shrunk(base_bytes);
        std::memcpy(shrunk.data(), input_.data() + read_idx_, remaining);
        input_.swap(shrunk);
        read_idx_ = 0;
        write_idx_ = remaining;
      } else if (read_idx_ >= input_.size() / 2) {
        Compact();
      }
    }
    return std::move(input_charge_);
  }

  void Reply(std::vector<std::byte> output, ResourceCharge charge) {
    output_ = std::move(output);
    output_charge_ = std::move(charge);
    sent_ = 0;
    const auto now = std::chrono::steady_clock::now();
    output_started_ = now;
    last_active_ = now;
  }
  auto OutputStarted() const -> std::chrono::steady_clock::time_point { return output_started_; }
  auto HasOutput() const -> bool { return !output_.empty(); }
  auto Send() -> Result {
    const auto end = std::min(output_.size(), sent_ + kPerTurnBudget);
    while (sent_ < end) {
      auto count = send(fd_, output_.data() + sent_, end - sent_, MSG_NOSIGNAL);
      if (count > 0) {
        sent_ += static_cast<size_t>(count);
        last_active_ = std::chrono::steady_clock::now();
      } else if (count < 0 && errno == EINTR) {
        continue;
      } else if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return Result::Waiting;
      } else {
        return Result::Closed;
      }
    }
    if (sent_ != output_.size()) return Result::Waiting;
    std::vector<std::byte>().swap(output_);
    output_charge_ = {};
    return Result::Ready;
  }

 private:
  auto Readable() const -> size_t { return write_idx_ - read_idx_; }
  auto Writable() const -> size_t { return input_.size() - write_idx_; }
  void Compact() {
    const size_t remaining = Readable();
    if (remaining > 0 && read_idx_ > 0) {
      std::memmove(input_.data(), input_.data() + read_idx_, remaining);
    }
    read_idx_ = 0;
    write_idx_ = remaining;
  }

  template <typename Size>
  auto TryResolveFrame(Size payload_size, size_t copies) -> Result {
    if (expected_size_ == 0 && Readable() >= prefix_) {
      const auto payload = payload_size(ByteView{input_.data() + read_idx_, prefix_});
      if (payload > std::numeric_limits<size_t>::max() - prefix_ - sizeof(uint32_t)) {
        return Result::Closed;
      }
      const auto frame_size = prefix_ + payload + sizeof(uint32_t);
      if (copies != 0 && frame_size > (std::numeric_limits<size_t>::max() - 4096) / copies) {
        return Result::Closed;
      }
      const auto bytes = 4096 + copies * frame_size;
      if (memory_ && !memory_->Reserve(bytes, false)) return Result::Closed;
      if (memory_) input_charge_ = ResourceCharge(memory_, bytes, false);
      expected_size_ = frame_size;
      if (input_.size() - read_idx_ < expected_size_) {
        Compact();
        if (input_.size() < expected_size_) {
          input_.resize(expected_size_);
        }
      }
    }
    if (expected_size_ != 0 && Readable() >= expected_size_) {
      return Result::Ready;
    }
    return Result::Waiting;
  }

  int fd_;
  size_t prefix_;
  std::shared_ptr<ResourceAccount> memory_;
  std::vector<std::byte> input_, output_;
  size_t read_idx_{0}, write_idx_{0}, expected_size_{0}, sent_{0};
  ResourceCharge input_charge_, output_charge_;
  std::chrono::steady_clock::time_point started_{}, last_active_{}, output_started_{};
};
}  // namespace bustub
