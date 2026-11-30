//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// state_machine.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "recovery/durable_storage.h"
#include "recovery/log_codec.h"
#include "recovery/snapshot_stream.h"

namespace bustub {
class NodeStorage;
struct ObjectKey;
struct StateMachineRecoveryPoint {
  uint64_t index_, term_;
};

enum class SnapshotPhase : uint8_t {
  None = 0,
  Capture = 1,
  Clone = 2,
  Seal = 3,
  CheckpointPublish = 4,
  ExportEnum = 5,
  ExportCrc = 6,
  ExportShare = 7,
  ExportDone = 8,
  Publish = 9,
  Cancel = 10,
};

struct SnapshotProgress {
  SnapshotPhase phase_{SnapshotPhase::None};
  uint64_t index_{0};
};

inline auto SnapshotPhaseName(SnapshotPhase phase) noexcept -> const char * {
  switch (phase) {
    case SnapshotPhase::None: return "none";
    case SnapshotPhase::Capture: return "capture";
    case SnapshotPhase::Clone: return "clone";
    case SnapshotPhase::Seal: return "seal";
    case SnapshotPhase::CheckpointPublish: return "checkpoint_publish";
    case SnapshotPhase::ExportEnum: return "export_enum";
    case SnapshotPhase::ExportCrc: return "export_crc";
    case SnapshotPhase::ExportShare: return "export_share";
    case SnapshotPhase::ExportDone: return "export_done";
    case SnapshotPhase::Publish: return "publish";
    case SnapshotPhase::Cancel: return "cancel";
  }
  return "none";
}

class AtomicSnapshotProgress {
 public:
  void Store(SnapshotPhase phase, uint64_t index) noexcept {
    packed_.store((index << 4) | static_cast<uint64_t>(phase), std::memory_order_release);
  }
  auto Load() const noexcept -> SnapshotProgress {
    const auto packed = packed_.load(std::memory_order_acquire);
    return {static_cast<SnapshotPhase>(packed & 0xFU), packed >> 4};
  }

 private:
  std::atomic<uint64_t> packed_{0};
};

struct SharedSnapshotResult {
  uint64_t size_;
  uint32_t checksum_;
};
// Owns immutable business content, including dirty-page copies and range leases.
// Invoked only after the existing background executor accepts that ownership.
using SharedSnapshotWriter = std::function<SharedSnapshotResult(NodeStorage &, const ObjectKey &, uint64_t)>;
/** Owns a fully built, verified candidate until publication succeeds. Dropping
 * it cancels preparation without touching the active state. Install is called
 * once by the same serialized Raft owner, after durable publication. */
class PreparedSnapshot {
 public:
  virtual ~PreparedSnapshot() = default;
  virtual void Install() = 0;
};

class RaftStateMachine {
 public:
  virtual ~RaftStateMachine() = default;
  /** Read-only admission check that must complete before a proposal is appended. */
  virtual void ValidateProposalPayload(EntryType type, const std::vector<std::byte> &payload) const = 0;
  /** Entries beyond this prefix depend on earlier, uncommitted proposals and
   * must be retried after publication, never durably rejected. State machines
   * with cross-entry preconditions override this; plain KV writes are independent. */
  virtual auto IndependentProposalPrefix(const std::vector<ReplicatedLogEntry> &entries) const -> size_t {
    return entries.size();
  }
  virtual void Apply(const ReplicatedLogEntry &entry) = 0;
  virtual auto LastApplied() const -> uint64_t = 0;
  /** Optional durable local base, validated against the committed Raft history. */
  virtual auto LocalRecoveryPoint() const -> std::optional<StateMachineRecoveryPoint> { return std::nullopt; }
  /** Cancel only rejected snapshot admission retries while the protocol drains. */
  virtual void SetSnapshotDraining(bool draining) {}
  virtual void DrainCheckpoint() {}
  virtual void SetRaftSnapshotProgress(SnapshotPhase phase, uint64_t index) noexcept {}
  virtual void WriteSnapshot(const SnapshotAppend &append) const = 0;
  virtual auto SupportsSharedSnapshot(const NodeStorage &storage, uint64_t index) const -> bool { return false; }
  /** Optional local sharing into an empty, unpublished F25-owned object.
   * nullopt means unsupported, before changing the destination. Errors after
   * admission propagate; they must not trigger a canonical fallback. */
  virtual auto CaptureSharedSnapshot(NodeStorage &storage, uint64_t index, uint64_t term) -> SharedSnapshotWriter {
    return {};
  }
  virtual auto WriteSharedSnapshot(NodeStorage &storage, const ObjectKey &destination, uint64_t index, uint64_t term,
                                   uint64_t limit) -> std::optional<SharedSnapshotResult> {
    return std::nullopt;
  }
  virtual auto PrepareSnapshot(const SnapshotInput &payload, uint64_t index) -> std::unique_ptr<PreparedSnapshot> = 0;
  virtual void ValidateSnapshot(const SnapshotInput &payload, uint64_t index) = 0;
  virtual void LoadSnapshot(const SnapshotInput &payload, uint64_t index) = 0;
  virtual void CreateSnapshotFile(const std::filesystem::path &path) const = 0;
  /** Fully validate a staged snapshot without replacing published state. */
  virtual void ValidateSnapshotFile(const DurableFileSlice &payload, uint64_t last_included_index) = 0;
  virtual void InstallSnapshotFile(const DurableFileSlice &payload, uint64_t last_included_index) = 0;
};

enum class KvOperation : uint32_t { PUT = 1, DELETE = 2 };

struct KvCommand {
  uint32_t format_version_{1};
  KvOperation operation_{KvOperation::PUT};
  std::string key_;
  std::string value_;
};

class KvCommandCodec {
 public:
  static auto Encode(const KvCommand &command) -> std::vector<std::byte>;
  static auto Decode(const std::vector<std::byte> &bytes) -> KvCommand;
};

class KvStateMachine : public RaftStateMachine {
 public:
  void ValidateProposalPayload(EntryType type, const std::vector<std::byte> &payload) const override;
  void Apply(const ReplicatedLogEntry &entry) override;
  auto LastApplied() const -> uint64_t override { return last_applied_; }
  /** Small-state conveniences retained for direct unit tests. */
  auto CreateSnapshot() const -> std::vector<std::byte>;
  void InstallSnapshot(const std::vector<std::byte> &payload, uint64_t last_included_index);
  void WriteSnapshot(const SnapshotAppend &append) const override;
  auto PrepareSnapshot(const SnapshotInput &payload, uint64_t index) -> std::unique_ptr<PreparedSnapshot> override;
  void ValidateSnapshot(const SnapshotInput &payload, uint64_t index) override;
  void LoadSnapshot(const SnapshotInput &payload, uint64_t index) override;
  void CreateSnapshotFile(const std::filesystem::path &path) const override;
  void ValidateSnapshotFile(const DurableFileSlice &payload, uint64_t last_included_index) override;
  void InstallSnapshotFile(const DurableFileSlice &payload, uint64_t last_included_index) override;
  auto Get(std::string_view key) const -> std::optional<std::string>;
  auto Data() const -> const std::map<std::string, std::string> & { return data_; }

 private:
  struct Prepared;
  uint64_t last_applied_{0};
  std::map<std::string, std::string> data_;
};

}  // namespace bustub
