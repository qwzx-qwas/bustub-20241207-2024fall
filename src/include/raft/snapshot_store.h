//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// snapshot_store.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <stdexcept>
#include <utility>
#include <vector>

#include "recovery/durable_storage.h"
#include "recovery/snapshot_stream.h"

namespace bustub {
/** Invalid peer input; storage failures must retain their original exception type. */
class SnapshotProtocolError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};
class RaftObjectStorage;
class ObjectSnapshotStore;
class RaftStateMachine;

struct RaftSnapshot {
  uint32_t format_version_{1};
  uint64_t generation_{0};
  std::string snapshot_id_;
  uint64_t last_included_index_{0};
  uint64_t last_included_term_{0};
  uint64_t payload_size_{0};
  uint32_t payload_checksum_{0};
};

/** F25 unpublished candidate. Build owns frozen inputs and runs off-protocol;
 * Publish/Cancel are called by the serialized owner only after Build finishes. */
struct SnapshotCapture {
  uint64_t index_, term_;
  std::function<void()> build_;
  std::function<RaftSnapshot()> publish_;
  std::function<void()> cancel_;
};

struct SnapshotReuse {
  uint64_t offset_;
  uint64_t length_;
};

struct SnapshotChunk {
  std::string snapshot_id_;
  uint64_t last_included_index_{0};
  uint64_t last_included_term_{0};
  uint64_t offset_{0};
  uint64_t total_size_{0};
  uint32_t payload_checksum_{0};
  bool done_{false};
  std::vector<std::byte> data_;
  uint64_t delta_session_{0};
  std::optional<SnapshotReuse> reuse_{std::nullopt};
};

struct SnapshotDelta {
  RaftSnapshot base_;
  // Owns both immutable input leases; produces one bounded target range.
  std::function<SnapshotChunk(uint64_t, size_t)> chunk_;
};

struct SnapshotDeltaOffer {
  RaftSnapshot base_;
  // Pins target/base immediately; mapping comparison is deferred until Accepted.
  std::function<std::optional<SnapshotDelta>()> plan_;
};

enum class SnapshotStageStatus { IN_PROGRESS, COMPLETE, DUPLICATE_COMPLETE };

struct SnapshotStageResult {
  SnapshotStageStatus status_;
  /** First unaccepted target byte in this session; REUSE counts logical bytes.
   * This is not a durable restart cursor: interrupted receives start from zero. */
  uint64_t next_offset_;
};

/** Versioned, checksummed full-state snapshot publication and chunk staging for the V1 experiment. */
class SnapshotStore {
 public:
  /** Course-scale file safety bound, not an allocation or a production capacity claim. */
  static constexpr uint64_t MAX_SNAPSHOT_BYTES = 1ULL << 30U;
  static constexpr size_t STREAM_CHUNK_BYTES = 1U * 1024U * 1024U;

  static auto Open(std::filesystem::path directory, std::shared_ptr<DurableStorage> storage)
      -> std::unique_ptr<SnapshotStore>;

  static auto OpenObjects(std::shared_ptr<RaftObjectStorage> storage) -> std::unique_ptr<SnapshotStore>;
  auto HasCandidateBudget() const noexcept -> bool;
  void SetSnapshotQuotaDeferred(bool deferred) noexcept;
  auto SnapshotQuotaDeferred() const noexcept -> bool;
  void EnterDraining();
  void LeaveDraining();
  auto Capture(uint64_t index, uint64_t term, RaftStateMachine &machine) -> RaftSnapshot;
  auto PrepareCapture(uint64_t index, uint64_t term, RaftStateMachine &machine) -> std::shared_ptr<SnapshotCapture>;
  auto Input(const RaftSnapshot &snapshot) -> SnapshotInput;
  auto StagedInput(std::string_view id) -> std::optional<SnapshotInput>;
  auto PublishStaged(std::string_view id, bool retain) -> RaftSnapshot;
  auto Latest() const -> std::optional<RaftSnapshot>;
  /** Oldest snapshot that still has to remain recoverable with the local bridge log. */
  auto OldestRetained() const -> std::optional<RaftSnapshot>;
  /** Drop the previous generation after the caller has durably rebased recovery on the verified latest image. */
  void RetainOnlyLatest();
  /** Compatibility helper for small tests. The formal runtime path uses PublishFile. */
  auto Publish(uint64_t last_included_index, uint64_t last_included_term, const std::vector<std::byte> &payload,
               bool retain_previous = true) -> RaftSnapshot;
  auto PublishFile(uint64_t last_included_index, uint64_t last_included_term, const std::filesystem::path &payload_path,
                   bool retain_previous = true) -> RaftSnapshot;

  /** Stable test/transport view: reads at most maximum_size bytes from the immutable payload. */
  auto ReadPayloadChunk(const RaftSnapshot &snapshot, uint64_t offset, size_t maximum_size) -> std::vector<std::byte>;
  auto PayloadFile(const RaftSnapshot &snapshot) -> DurableFileSlice;
  /** Returns a store-owned scratch path that a state machine may fill sequentially. */
  auto PrepareCapturePath() -> std::filesystem::path;
  void CancelCapture();

  auto OfferDelta(const RaftSnapshot &target) -> std::optional<SnapshotDeltaOffer>;
  auto BeginDelta(const RaftSnapshot &target, const RaftSnapshot &base, uint64_t session) -> bool;
  auto StageChunk(const SnapshotChunk &chunk) -> SnapshotStageResult;
  auto Staged(std::string_view snapshot_id) const -> std::optional<RaftSnapshot>;
  auto StagedPayloadFile(std::string_view snapshot_id) const -> std::optional<DurableFileSlice>;
  void CancelStaged(std::string_view snapshot_id);

 private:
  friend class SnapshotStoreTestPeer;
  struct Download {
    std::string snapshot_id_;
    uint64_t last_included_index_;
    uint64_t last_included_term_;
    uint64_t total_size_;
    uint32_t payload_checksum_;
    bool complete_{false};
    uint64_t received_size_{0};
  };

  struct SnapshotFileView {
    RaftSnapshot snapshot_;
    uint64_t payload_offset_;
  };

  SnapshotStore(std::filesystem::path directory, std::shared_ptr<DurableStorage> storage)
      : directory_(std::move(directory)),
        current_path_(directory_ / "CURRENT"),
        download_path_(directory_ / "SNAPSHOT-DOWNLOAD.tmp"),
        capture_path_(directory_ / "SNAPSHOT-CAPTURE.tmp"),
        storage_(std::move(storage)) {}

  static auto EncodeCurrent(const RaftSnapshot &snapshot, std::string_view file_name, uint32_t file_checksum)
      -> std::vector<std::byte>;
  auto ReadSnapshotFile(uint64_t generation) -> SnapshotFileView;
  void WriteSnapshotFile(const RaftSnapshot &snapshot, const std::filesystem::path &payload_path,
                         const std::filesystem::path &output_path);
  auto ChecksumRange(const std::filesystem::path &path, uint64_t offset, uint64_t size, uint32_t initial_checksum = 0)
      -> uint32_t;
  void PruneSnapshots();
  void Recover();

  std::shared_ptr<ObjectSnapshotStore> object_;
  std::filesystem::path directory_;
  std::filesystem::path current_path_;
  std::filesystem::path download_path_;
  std::filesystem::path capture_path_;
  std::shared_ptr<DurableStorage> storage_;
  std::optional<RaftSnapshot> latest_;
  std::optional<RaftSnapshot> previous_;
  std::optional<Download> download_;
  std::map<uint64_t, uint64_t> payload_offsets_;
  std::map<uint64_t, std::weak_ptr<void>> file_readers_;
};

}  // namespace bustub
