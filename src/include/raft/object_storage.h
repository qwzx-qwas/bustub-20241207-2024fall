// Raft-owned object namespace. The caller opens B/object IO before this context.
#pragma once

#include <atomic>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "storage/disk/node_storage.h"

namespace bustub {
/** Ownership pressure needs reclamation, not metadata admission retries. */
class ObjectOwnershipQuotaBusy : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

struct RaftObjectOptions {
  uint64_t segment_bytes_;
  uint64_t io_chunk_bytes_;
  uint64_t max_log_bytes_;
  size_t max_log_entries_;
  size_t max_batch_entries_;
  uint64_t max_batch_bytes_;
  uint64_t max_snapshot_bytes_;
  size_t max_owned_objects_;
};
class ObjectLogStore;
class ObjectSnapshotStore;
class StableStore;
class LogStore;
/** Explicit Create/Open, no migration or format fallback. One context per Raft
 * namespace, shared by the three stores. NodeStorage outlives all sessions.
 * Maintenance is bounded and scheduled by NodeStorage's existing GC role. */
class RaftObjectStorage {
 public:
  static auto Create(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options)
      -> std::shared_ptr<RaftObjectStorage>;
  static auto Open(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options)
      -> std::shared_ptr<RaftObjectStorage>;
  /** Bind a provisioned namespace to its static Raft member before recovery. */
  void EnsureIdentity(uint64_t node, const std::string &group, const std::vector<uint64_t> &voters);
  /** Perform at most limit log-cleaning / ownership-retirement steps. Each
   * unmap/trim touches at most one mapping and io_chunk_bytes_ bytes; relocation
   * also observes the existing batch limits. Never remove a leased body.
   * Returns the number of completely removed bodies, not partial steps.
   * One serialized maintenance caller per context. */
  auto Collect(size_t limit) -> size_t;
  auto HasCandidateBudget() const noexcept -> bool;
  void SetSnapshotQuotaDeferred(bool deferred) noexcept;
  auto SnapshotQuotaDeferred() const noexcept -> bool;
  void EnterDraining();
  void LeaveDraining();
  auto IsDraining() const noexcept -> bool { return draining_flag_.load(); }
  auto DrainingFlag() const noexcept -> const std::atomic<bool> * { return &draining_flag_; }

 private:
  friend class RaftObjectStorageTestPeer;
  friend class ObjectLogStore;
  friend class ObjectSnapshotStore;
  friend class StableStore;
  friend class LogStore;
  struct State;
  RaftObjectStorage(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options);
  auto Key(uint64_t number) const -> ObjectKey { return {space_, number}; }
  auto Control(uint64_t owner, uint64_t item) -> std::optional<std::vector<std::byte>>;
  auto Scan(uint64_t owner) -> std::vector<ObjectControlEntry>;
  auto Change(uint64_t owner, uint64_t item, std::optional<std::vector<std::byte>> value) -> ObjectControlMutation;
  void Commit(ObjectTransaction transaction);
  enum class TryCommitResult { Durable, NotAdmitted, SpaceUnavailable, Failed, Indeterminate, Error };
  struct TrySubmission {
    TryCommitResult result_;
    std::exception_ptr error_{nullptr};
  };
  auto TryCommitDetailed(ObjectTransaction transaction) -> TrySubmission;
  void RetireOrDefer(uint64_t object, uint64_t kind);
  void Check(const std::vector<ObjectControlMutation> &controls) const;
  auto Candidate(uint64_t kind, bool cancel_on_drain = false) -> uint64_t;
  auto TryCandidate(uint64_t kind) -> std::optional<uint64_t>;
  auto Own(uint64_t object, uint64_t kind, uint64_t status) -> ObjectControlMutation;
  auto Lease(uint64_t object) -> std::shared_ptr<void>;
  void Append(uint64_t object, const std::vector<std::byte> &bytes);
  void CommitCancelOnDrain(ObjectTransaction transaction);
  void AppendCancelOnDrain(uint64_t object, const std::vector<std::byte> &bytes);
  void ResizeCancelOnDrain(uint64_t object, uint64_t size);
  auto TryAppend(uint64_t object, const std::vector<std::byte> &bytes, size_t &offset) -> TryCommitResult;
  auto Read(uint64_t object, uint64_t offset, size_t size) -> std::vector<std::byte>;
  void AttachLog(const std::shared_ptr<ObjectLogStore> &log);
  auto DeferredCount() const -> size_t;
  auto RecordedError() const -> std::exception_ptr;
  std::shared_ptr<NodeStorage> storage_;
  uint64_t space_;
  RaftObjectOptions options_;
  std::shared_ptr<State> state_;
  std::mutex allocation_mutex_;
  uint64_t next_object_{16};
  std::atomic<size_t> owned_objects_{0};
  std::atomic<bool> snapshot_quota_deferred_{false};
  std::mutex draining_mutex_;
  uint32_t draining_depth_{0};
  std::atomic<bool> draining_flag_{false};
  std::atomic<uint64_t> relocation_reset_epoch_{0};  // Restart resets optional log relocation backoff.
  std::atomic<size_t> in_flight_try_commits_{0};
  std::atomic<size_t> in_flight_metadata_waits_{0};
  std::atomic<size_t> candidate_full_retries_{0};  // Read-only barrier for shutdown admission tests.
  uint64_t gc_cursor_{0};
  std::weak_ptr<ObjectLogStore> log_;
  bool log_turn_{true};
};
}  // namespace bustub
