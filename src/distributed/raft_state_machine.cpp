//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// raft_state_machine.cpp
//
//===----------------------------------------------------------------------===//

#include "distributed/raft_state_machine.h"
#include "storage/disk/storage_error_policy.h"

#include <algorithm>
#include <array>
#include <condition_variable>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>

#include "binder/binder.h"
#include "buffer/buffer_pool_manager.h"
#include "catalog/catalog_snapshot.h"
#include "common/byte_codec.h"
#include "common/config.h"
#include "concurrency/transaction_manager.h"
#include "distributed/client_protocol.h"
#include "distributed/sql_command_preparer.h"
#include "execution/execution_engine.h"
#include "execution/executor_context.h"
#include "optimizer/optimizer.h"
#include "planner/planner.h"
#include "raft/snapshot_store.h"
#include "recovery/canonical_snapshot.h"
#include "recovery/page_snapshot.h"
#include "storage/byte_range.h"
#include "storage/disk/disk_manager.h"
#include "storage/disk/node_storage.h"

namespace bustub {
namespace {

constexpr std::array<std::byte, 8> BUNDLE_MAGIC{std::byte{'B'}, std::byte{'S'}, std::byte{'B'}, std::byte{'U'},
                                                std::byte{'N'}, std::byte{'D'}, std::byte{'0'}, std::byte{'1'}};
static_assert(BusTubSnapshotBundleCodec::MAX_STREAM_BUNDLE_BYTES == SnapshotStore::MAX_SNAPSHOT_BYTES);

void PutBlob(ByteWriter *writer, const std::vector<std::byte> &bytes) {
  writer->PutU64(bytes.size());
  writer->PutBytes(bytes);
}

auto ReadBlob(ByteReader *reader) -> std::vector<std::byte> {
  const auto size = reader->ReadU64();
  if (size > BusTubSnapshotBundleCodec::MAX_IN_MEMORY_BUNDLE_BYTES || size > reader->Remaining()) {
    throw std::runtime_error("BusTub snapshot bundle blob exceeds its frame");
  }
  return reader->ReadBytes(static_cast<size_t>(size));
}

auto GenerationName(uint64_t generation) -> std::string {
  std::ostringstream output;
  output << "state-" << std::setw(20) << std::setfill('0') << generation;
  return output.str();
}

auto ReadExact(const SnapshotInput &slice, size_t maximum_size, std::string_view name) -> std::vector<std::byte> {
  if (slice.size_ > maximum_size) {
    throw SnapshotProtocolError(std::string(name) + " exceeds its limit");
  }
  auto bytes = slice.Read(0, static_cast<size_t>(slice.size_));
  if (bytes.size() != slice.size_) {
    throw std::runtime_error(std::string(name) + " was truncated");
  }
  return bytes;
}

auto ChecksumSlice(const SnapshotInput &slice, uint32_t initial = 0) -> uint32_t {
  uint32_t checksum = initial;
  uint64_t consumed = 0;
  while (consumed < slice.size_) {
    constexpr size_t chunk_size = 1U * 1024U * 1024U;
    const auto request = static_cast<size_t>(std::min<uint64_t>(chunk_size, slice.size_ - consumed));
    const auto chunk = slice.Read(consumed, request);
    if (chunk.size() != request) {
      throw std::runtime_error("snapshot bundle was truncated during streaming checksum");
    }
    checksum = Crc32cExtend(checksum, chunk.data(), chunk.size());
    consumed += chunk.size();
  }
  return checksum;
}

auto AppendSlice(const SnapshotInput &slice, const SnapshotAppend &append, uint32_t initial_checksum) -> uint32_t {
  uint32_t checksum = initial_checksum;
  uint64_t consumed = 0;
  while (consumed < slice.size_) {
    constexpr size_t chunk_size = 1U * 1024U * 1024U;
    const auto request = static_cast<size_t>(std::min<uint64_t>(chunk_size, slice.size_ - consumed));
    const auto chunk = slice.Read(consumed, request);
    if (chunk.size() != request) {
      throw std::runtime_error("canonical snapshot file was truncated while bundling");
    }
    append(chunk);
    checksum = Crc32cExtend(checksum, chunk.data(), chunk.size());
    consumed += chunk.size();
  }
  return checksum;
}

void CopySlice(DurableStorage *storage, const SnapshotInput &slice, const std::filesystem::path &output) {
  storage->WriteFile(output, {});
  static_cast<void>(AppendSlice(
      slice, [&](const auto &bytes) { storage->AppendFile(output, bytes); }, 0));
}

}  // namespace

void WorkspaceRetirer::Enqueue(uint64_t space) {
  std::lock_guard lock(mutex_);
  pending_.insert(space);
}
void WorkspaceRetirer::Collect(size_t budget, const std::atomic<bool> *cancelled) {
  auto storage = storage_.lock();
  if (!storage) return;
  if (!cancelled) cancelled = &cancelled_;
  {
    std::lock_guard lock(mutex_);
    if (collecting_ || error_) return;
    collecting_ = true;
  }
  try {
    size_t stalled_consecutive = 0;
    while (budget != 0 && !cancelled_.load() && !cancelled->load()) {
      uint64_t space = 0;
      size_t queue_size = 0;
      {
        std::lock_guard lock(mutex_);
        queue_size = pending_.size();
        if (queue_size == 0 || stalled_consecutive >= queue_size) break;
        auto it = pending_.upper_bound(cursor_);
        if (it == pending_.end()) it = pending_.begin();
        space = *it;
      }
      --budget;
      const auto result = ObjectPageStorage::RetireStep(*storage, space, options_, cancelled);
      if (result == ObjectPageStorage::RetireResult::Completed ||
          result == ObjectPageStorage::RetireResult::ProtectedRoot) {
        std::lock_guard lock(mutex_);
        pending_.erase(space);
        cursor_ = space;
        stalled_consecutive = 0;
      } else if (result == ObjectPageStorage::RetireResult::Progressed) {
        stalled_consecutive = 0;
      } else {
        // SpaceUnavailable or Yielded: advance cursor so a blocked head cannot starve
        // reclaimable tail workspaces, while consuming budget and bounding full scans.
        std::lock_guard lock(mutex_);
        cursor_ = space;
        ++stalled_consecutive;
      }
    }
  } catch (...) {
    std::lock_guard lock(mutex_);
    error_ = std::current_exception();
    // Fence this coordinator, not GarbageLoop's independent metadata maintenance.
    LOG_ERROR("workspace retirement failed; further retirement requires recovery");
  }
  std::lock_guard lock(mutex_);
  collecting_ = false;
}
void BusTubRaftStateMachine::CollectRetiredWorkspaces(size_t budget) {
  if (workspace_retirer_) workspace_retirer_->Collect(budget);
}

struct BusTubRaftStateMachine::WorkingState {
  std::shared_ptr<ObjectPageStorage> object_pages_;
  std::weak_ptr<WorkspaceRetirer> retirer_;
  std::unique_ptr<DiskManager> disk_manager_;
  std::unique_ptr<BufferPoolManager> buffer_pool_manager_;
  std::unique_ptr<Catalog> catalog_;
  std::unique_ptr<SessionTable> sessions_;
  std::unique_ptr<TransactionManager> transaction_manager_;
  std::unique_ptr<ExecutionEngine> execution_engine_;
  // Replaced runtime states enqueue retirement without storage IO. At process shutdown the durable
  // workspace registry already makes abandoned cleanup resumable on Open.
  bool retire_on_destruction_{true};
  ~WorkingState() {
    if (object_pages_) {
      if (buffer_pool_manager_) {
        buffer_pool_manager_->Close();
      }
      if (retire_on_destruction_) {
        try {
          if (auto retirer = retirer_.lock()) retirer->Enqueue(object_pages_->Space());
        } catch (const std::exception &e) {
          // The persistent registry keeps cleanup resumable on the next Open.
          LOG_ERROR("working page retirement deferred: %s", e.what());
        }
      }
    }
  }
};

struct BusTubRaftStateMachine::CheckpointWorker {
  std::mutex mutex_;
  std::condition_variable changed_;
  bool stop_{false}, busy_{false};
  uint64_t index_{0}, term_{0}, published_{0};
  std::optional<uint64_t> blocked_free_epoch_;
  std::chrono::milliseconds space_backoff_{25};
  std::chrono::steady_clock::time_point retry_after_{};
  std::exception_ptr error_;
  std::thread thread_;
  explicit CheckpointWorker(BusTubRaftStateMachine *owner, uint64_t published) : published_(published) {
    thread_ = std::thread([this, owner] {
      std::unique_lock lock(mutex_);
      for (;;) {
        changed_.wait(lock, [&] { return stop_ || busy_; });
        if (stop_ && !busy_) return;
        const auto index = index_, term = term_;
        lock.unlock();
        std::exception_ptr error;
        bool transient_space = false;
        try {
          owner->BuildLocalCheckpoint(index, term);
        } catch (const ObjectRetryCancelled &) {
          // The unpublished candidate stays in the durable workspace registry.
          owner->checkpoint_progress_.Store(SnapshotPhase::None, 0);
        } catch (...) {
          const auto caught = std::current_exception();
          if (IsTransientSpaceError(caught)) {
            transient_space = true;
            owner->checkpoint_progress_.Store(SnapshotPhase::None, 0);
          } else {
            error = caught;
          }
        }
        lock.lock();
        if (transient_space) {
          retry_after_ = std::chrono::steady_clock::now() + space_backoff_;
          space_backoff_ = std::min(space_backoff_ * 2, std::chrono::milliseconds(500));
          if (owner->page_deployment_ && owner->page_deployment_->storage_) {
            blocked_free_epoch_ = owner->page_deployment_->storage_->DataFreeEpoch();
          }
        } else if (!error) {
          blocked_free_epoch_.reset();
          space_backoff_ = std::chrono::milliseconds(25);
          retry_after_ = {};
        } else {
          error_ = error;
        }
        busy_ = false;
        changed_.notify_all();
      }
    });
  }
  ~CheckpointWorker() {
    {
      std::lock_guard lock(mutex_);
      stop_ = true;
      changed_.notify_all();
    }
    thread_.join();
  }
};

namespace {
template <typename F>
auto RetrySnapshotRead(NodeStorage &storage, const std::atomic<bool> &cancelled, F &&read) -> decltype(read()) {
  for (;;) {
    if (cancelled.load()) throw ObjectRetryCancelled();
    try {
      return read();
    } catch (const MetadataCommitBusy &) {
      storage.WaitForRetry(&cancelled);
    } catch (const ObjectIOBusy &) {
      storage.WaitForRetry(&cancelled);
    }
  }
}
constexpr std::array<std::byte, 8> CHECKPOINT_MAGIC{std::byte{'B'}, std::byte{'S'}, std::byte{'A'}, std::byte{'C'},
                                                    std::byte{'K'}, std::byte{'P'}, std::byte{'0'}, std::byte{'1'}};
constexpr size_t CHECKPOINT_LIMIT = 128U * 1024U * 1024U + 64;
struct BusinessCheckpoint {
  StateMachineRecoveryPoint point_;
  std::vector<std::byte> catalog_, sessions_;
};
enum class CheckpointSubmitOutcome { NotCommitted, Durable, Indeterminate };
void SubmitCheckpoint(NodeStorage &storage, ObjectTransaction &tx, const std::atomic<bool> *cancelled = nullptr,
                      CheckpointSubmitOutcome *outcome = nullptr) {
  if (outcome) *outcome = CheckpointSubmitOutcome::NotCommitted;
  for (;;) {
    if (cancelled && cancelled->load()) throw ObjectRetryCancelled();
    auto submission = storage.SubmitObjects(tx);
    if (submission.admission_ == IOAdmission::Full) {
      storage.WaitForRetry(cancelled);
      continue;
    }
    if (!submission.ticket_) throw std::runtime_error("checkpoint storage stopped");
    if (!cancelled) {
      submission.ticket_->Wait();
    } else {
      while (!submission.ticket_->WaitFor(std::chrono::milliseconds(1))) {
        if (cancelled->load()) {
          submission.ticket_->Cancel();
          submission.ticket_->Wait();
          break;
        }
      }
    }
    // Record authority before any terminal error is rethrown.
    const auto disposition = submission.ticket_->Disposition();
    if (outcome) {
      *outcome = disposition == ObjectTransactionDisposition::Durable ? CheckpointSubmitOutcome::Durable
                 : disposition == ObjectTransactionDisposition::Indeterminate ? CheckpointSubmitOutcome::Indeterminate
                                                                            : CheckpointSubmitOutcome::NotCommitted;
    }
    const auto &r = submission.ticket_->Result();
    if (r.outcome_ != JournalOutcome::Durable) {
      if (r.error_) std::rethrow_exception(r.error_);
      throw std::runtime_error("checkpoint publication is not durable");
    }
    return;
  }
}
auto CheckpointSpace(NodeStorage &storage, ObjectKey registry) -> uint64_t {
  const auto root = storage.Objects().Control(registry, 0);
  if (!root) return 0;
  ByteReader r(*root);
  const auto space = r.ReadU64();
  if (space == 0 || !r.Empty()) throw std::runtime_error("invalid business checkpoint root");
  return space;
}
auto ReadBusinessCheckpoint(NodeStorage &storage, uint64_t space) -> BusinessCheckpoint {
  const ObjectKey key{space, 0};
  const auto size = storage.Objects().Describe(key).size_;
  if (size > CHECKPOINT_LIMIT) throw std::runtime_error("business checkpoint manifest exceeds limit");
  std::vector<std::byte> bytes(size);
  for (uint64_t offset = 0; offset < size;) {
    const auto take = std::min<uint64_t>(storage.PageIO().max_read_bytes_, size - offset);
    auto read = storage.ReadObject(storage.Objects(), key, offset, take);
    read.Wait();
    if (read.Size() != take) throw std::runtime_error("short business checkpoint manifest");
    read.CopyTo(bytes.data() + offset, take);
    offset += take;
  }
  const auto body = DecodeChecksummedFrame(CHECKPOINT_MAGIC.data(), CHECKPOINT_MAGIC.size(), bytes, CHECKPOINT_LIMIT,
                                           "business checkpoint");
  ByteReader r(body);
  BusinessCheckpoint result{{r.ReadU64(), r.ReadU64()}, {}, {}};
  const auto catalog_size = r.ReadU64();
  result.catalog_ = r.ReadBytes(catalog_size);
  const auto session_size = r.ReadU64();
  result.sessions_ = r.ReadBytes(session_size);
  if (!r.Empty() || result.point_.index_ == 0 || result.point_.index_ >= TXN_START_ID || result.point_.term_ == 0) {
    throw std::runtime_error("invalid business checkpoint boundary");
  }
  return result;
}
}  // namespace

struct BusTubRaftStateMachine::CapturedCheckpoint {
  std::shared_ptr<WorkingState> state_;
  BusinessCheckpoint record_;
  std::optional<PageCapture> pages_;
  std::optional<ObjectPageCapture> capture_;
};

BusTubRaftStateMachine::~BusTubRaftStateMachine() {
  if (checkpoint_) {
    std::unique_lock lock(checkpoint_->mutex_);
    checkpoint_->changed_.wait(lock, [&] { return !checkpoint_->busy_; });
  }
  checkpoint_.reset();
  if (state_) state_->retire_on_destruction_ = false;
}
auto BusTubRaftStateMachine::LocalRecoveryPoint() const -> std::optional<StateMachineRecoveryPoint> {
  std::lock_guard lock(lifecycle_mutex_);
  return recovered_point_;
}
auto BusTubRaftStateMachine::RequestCheckpoint(uint64_t index, uint64_t term) -> bool {
  if (!checkpoint_ || index == 0) return false;
  std::lock_guard lock(checkpoint_->mutex_);
  if (checkpoint_->error_) std::rethrow_exception(checkpoint_->error_);
  if (checkpoint_->busy_ || index <= checkpoint_->published_) return false;
  if (checkpoint_->blocked_free_epoch_) {
    const bool freed = page_deployment_ && page_deployment_->storage_ &&
                       page_deployment_->storage_->DataFreeEpoch() != *checkpoint_->blocked_free_epoch_;
    if (!freed && std::chrono::steady_clock::now() < checkpoint_->retry_after_) {
      return false;
    }
    if (freed) {
      checkpoint_->blocked_free_epoch_.reset();
      checkpoint_->space_backoff_ = std::chrono::milliseconds(25);
      checkpoint_->retry_after_ = {};
    }
  }
  checkpoint_->index_ = index;
  checkpoint_->term_ = term;
  checkpoint_->busy_ = true;
  checkpoint_->changed_.notify_all();
  return true;
}
auto BusTubRaftStateMachine::PollCheckpoint() -> uint64_t {
  if (!checkpoint_) return 0;
  std::lock_guard lock(checkpoint_->mutex_);
  if (checkpoint_->error_) std::rethrow_exception(checkpoint_->error_);
  return checkpoint_->published_;
}
void BusTubRaftStateMachine::DrainCheckpoint() {
  if (!checkpoint_) return;
  std::unique_lock lock(checkpoint_->mutex_);
  checkpoint_->changed_.wait(lock, [&] { return !checkpoint_->busy_; });
  if (checkpoint_->error_) std::rethrow_exception(checkpoint_->error_);
}
void BusTubRaftStateMachine::SetSnapshotDraining(bool draining) {
  std::lock_guard lock(snapshot_draining_mutex_);
  auto depth = snapshot_draining_depth_.load();
  if (draining) {
    if (depth == UINT32_MAX) throw std::overflow_error("snapshot draining depth overflow");
    ++depth;
  } else if (depth != 0) {
    --depth;
  }
  snapshot_draining_depth_.store(depth);
  snapshot_cancelled_.store(depth != 0);
}
void BusTubRaftStateMachine::OpenLocalCheckpoint() {
  auto &deployment = *page_deployment_;
  const auto space = CheckpointSpace(*deployment.storage_, deployment.pages_.registry_);
  if (space == 0) {
    ObjectPageStorage::RetireAbandoned(deployment.storage_, deployment.pages_);
    InitializeEmpty();
    return;
  }
  storage_->RemoveTree(runtime_directory_);
  storage_->CreateDirectories(runtime_directory_);
  active_directory_ = runtime_directory_ / GenerationName(next_generation_++);
  storage_->CreateDirectories(active_directory_);
  const auto record = ReadBusinessCheckpoint(*deployment.storage_, space);
  auto frozen = ObjectPageStorage::Open(deployment.storage_, space, deployment.pages_);
  const auto count = frozen->SealedPageCount();
  auto capture = frozen->Capture(count, std::nullopt);
  auto state = std::make_shared<WorkingState>();
  state->retirer_ = workspace_retirer_;
  state->object_pages_ = ObjectPageStorage::Clone(deployment.storage_, std::move(capture));
  state->buffer_pool_manager_ =
      std::make_unique<BufferPoolManager>(buffer_pool_size_, state->object_pages_, deployment.cache_);
  if (count > INT32_MAX) throw std::runtime_error("checkpoint has exhausted page identities");
  state->buffer_pool_manager_->SetNextPageIdForRecovery(static_cast<page_id_t>(count));
  const auto catalog = CatalogSnapshotCodec::Decode(record.catalog_);
  ValidateReplicatedCatalogV1(catalog);
  state->sessions_ = std::make_unique<SessionTable>();
  SessionSnapshotCodec::DecodeInto(record.sessions_, state->sessions_.get());
  state->sessions_->ValidateSnapshotBoundary(record.point_.index_);
  state->catalog_ = std::make_unique<Catalog>(state->buffer_pool_manager_.get(), nullptr, nullptr);
  CatalogSnapshotCodec::Restore(catalog, state->catalog_.get(), state->buffer_pool_manager_.get(), nullptr,
                                [index = record.point_.index_](const TupleMeta &meta) {
                                  if (meta.ts_ < 0 || static_cast<uint64_t>(meta.ts_) > index)
                                    throw std::runtime_error("checkpoint contains a row beyond its business boundary");
                                });
  state->transaction_manager_ = std::make_unique<TransactionManager>();
  state->transaction_manager_->catalog_ = state->catalog_.get();
  state->execution_engine_ = std::make_unique<ExecutionEngine>(
      state->buffer_pool_manager_.get(), state->transaction_manager_.get(), state->catalog_.get());
  state_ = std::move(state);
  fsm_ = std::make_unique<BusTubStateMachine>(state_->catalog_.get(), state_->sessions_.get(), &visibility_,
                                              record.point_.index_);
  recovered_point_ = record.point_;
  applied_term_ = record.point_.term_;
  ObjectPageStorage::RetireAbandoned(deployment.storage_, deployment.pages_, {space, state_->object_pages_->Space()});
}
void BusTubRaftStateMachine::BuildLocalCheckpoint(uint64_t requested_index, uint64_t requested_term) {
  std::lock_guard checkpoint_lock(checkpoint_build_mutex_);
  std::shared_ptr<WorkingState> state;
  {
    std::lock_guard lock(lifecycle_mutex_);
    state = state_;
  }
  state->buffer_pool_manager_->FlushDirtyPages(state->object_pages_->MaxBatchPages(), &snapshot_cancelled_);
  auto captured = CaptureCheckpoint(requested_index, requested_term, false);
  bool published_root = false;
  auto candidate = BuildCheckpoint(*captured, false, &published_root);
  struct NonRootCandidateGuard {
    std::shared_ptr<WorkspaceRetirer> retirer_;
    uint64_t space_;
    bool armed_;
    ~NonRootCandidateGuard() {
      if (armed_ && retirer_) retirer_->Enqueue(space_);
    }
  } retire_guard{workspace_retirer_, candidate->Space(), !published_root};
  checkpoint_progress_.Store(SnapshotPhase::None, 0);
}
auto BusTubRaftStateMachine::CaptureCheckpoint(uint64_t requested_index, uint64_t requested_term, bool exact)
    -> std::shared_ptr<CapturedCheckpoint> {
  auto result = std::make_shared<CapturedCheckpoint>();
  auto &state = result->state_;
  auto &record = result->record_;
  auto &pages = result->pages_;
  auto &capture = result->capture_;
  auto &track = exact ? raft_snapshot_progress_ : checkpoint_progress_;
  {
    std::lock_guard lock(lifecycle_mutex_);
    state = state_;
    auto exclusive = visibility_.LockExclusive();
    // A failed Apply may have changed pages without advancing LastApplied.
    if (fsm_->IsStopped()) {
      throw std::runtime_error("cannot capture checkpoint from a fail-stopped state machine");
    }
    const auto index = fsm_->LastApplied();
    track.Store(SnapshotPhase::Capture, index);
    const auto term = index == requested_index ? requested_term : applied_term_;
    if (index < requested_index || term == 0) throw std::runtime_error("checkpoint request lacks its applied term");
    if (exact && (index != requested_index || term != requested_term))
      throw std::runtime_error("snapshot capture lost its applied boundary");
    record.point_ = {index, term};
    state->sessions_->ValidateSnapshotBoundary(index);
    record.catalog_ = CatalogSnapshotCodec::Encode(CatalogSnapshotCodec::Capture(*state->catalog_));
    record.sessions_ = SessionSnapshotCodec::Encode(*state->sessions_);
    std::vector<page_id_t> selected;
    for (const auto &name : state->catalog_->GetTableNames()) {
      const auto limit = page_deployment_->cache_.arena_bytes_ / (2 * sizeof(page_id_t));
      if (selected.size() > limit) throw std::runtime_error("checkpoint page directory budget exceeded");
      const auto ids = state->catalog_->GetTable(name)->table_->CheckpointPages(limit - selected.size());
      selected.insert(selected.end(), ids.begin(), ids.end());
    }
    pages.emplace(state->buffer_pool_manager_->CapturePages(selected, page_deployment_->cache_.arena_bytes_));
    capture.emplace(state->object_pages_->Capture(pages->next_page_, std::move(selected)));
  }
  return result;
}
auto BusTubRaftStateMachine::BuildCheckpoint(CapturedCheckpoint &captured, bool raft_snapshot, bool *published_root)
    -> std::shared_ptr<ObjectPageStorage> {
  if (published_root) *published_root = false;
  auto &record = captured.record_;
  auto &pages = captured.pages_;
  auto &capture = captured.capture_;
  auto &deployment = *page_deployment_;
  auto &track = raft_snapshot ? raft_snapshot_progress_ : checkpoint_progress_;
  const auto index = record.point_.index_;
  track.Store(SnapshotPhase::Clone, index);
  auto candidate = ObjectPageStorage::Clone(deployment.storage_, std::move(*capture), &snapshot_cancelled_,
                                            [this](uint64_t space) { workspace_retirer_->Enqueue(space); });
  auto outcome = CheckpointSubmitOutcome::NotCommitted;
  try {
    capture.reset();  // Durable sharing now owns all captured persistent content.
    ObjectTransaction tx;
    std::set<uint64_t> domains;
    auto flush = [&] {
      if (!tx.objects_.empty()) SubmitCheckpoint(*deployment.storage_, tx, &snapshot_cancelled_);
      tx = {};
      domains.clear();
    };
    for (const auto &page : pages->dirty_) {
      const auto object = 1 + static_cast<uint64_t>(page.page_) / deployment.pages_.pages_per_object_;
      if (domains.count(object) || tx.objects_.size() == candidate->MaxBatchPages()) flush();
      domains.insert(object);
      ObjectMutation write{ObjectOperation::Write,
                           {candidate->Space(), object},
                           (page.page_ % deployment.pages_.pages_per_object_) * uint64_t{BUSTUB_PAGE_SIZE},
                           ObjectSizeMode::Fixed,
                           {}};
      const auto *begin = reinterpret_cast<const std::byte *>(page.bytes_.data());
      write.bytes_.assign(begin, begin + page.bytes_.size());
      tx.objects_.push_back(std::move(write));
    }
    flush();
    track.Store(SnapshotPhase::Seal, index);
    candidate->Seal(pages->next_page_, &snapshot_cancelled_);
    pages.reset();
    ByteWriter body;
    body.PutU64(record.point_.index_);
    body.PutU64(record.point_.term_);
    PutBlob(&body, record.catalog_);
    PutBlob(&body, record.sessions_);
    const auto bytes = EncodeChecksummedFrame(CHECKPOINT_MAGIC.data(), CHECKPOINT_MAGIC.size(), body.Data(),
                                              CHECKPOINT_LIMIT, "business checkpoint");
    const ObjectKey manifest{candidate->Space(), 0};
    tx.objects_.push_back({ObjectOperation::Create, manifest, 0, ObjectSizeMode::Variable, {}});
    SubmitCheckpoint(*deployment.storage_, tx, &snapshot_cancelled_);
    for (size_t cursor = 0; cursor < bytes.size();) {
      const auto take = std::min<uint64_t>(deployment.storage_->PageIO().max_write_bytes_, bytes.size() - cursor);
      tx = {};
      ObjectMutation write{ObjectOperation::Append, manifest, 0, ObjectSizeMode::Variable, {}};
      write.bytes_.assign(bytes.begin() + cursor, bytes.begin() + cursor + take);
      tx.objects_.push_back(std::move(write));
      SubmitCheckpoint(*deployment.storage_, tx, &snapshot_cancelled_);
      cursor += take;
    }
    uint64_t previous = 0;
    track.Store(SnapshotPhase::CheckpointPublish, index);
    // Read the current root outside lifecycle_mutex_ (serialized by checkpoint_build_mutex_)
    // so cold-read pressure never stalls Apply/SQL, then recheck publication conditions under lock.
    const auto existing_root = RetrySnapshotRead(*deployment.storage_, snapshot_cancelled_, [&] {
      return CheckpointSpace(*deployment.storage_, deployment.pages_.registry_);
    });
    {
      // Serialize the small recovery-root publication with state installation.
      // Clone, page IO and checksum work above never hold this lifecycle lock.
      std::lock_guard lifecycle(lifecycle_mutex_);
      if (captured.state_ == state_ && record.point_.index_ > PollCheckpoint()) {
        ByteWriter root;
        root.PutU64(candidate->Space());
        tx = {{}, {{deployment.pages_.registry_, 0, root.Take()}}};
        SubmitCheckpoint(*deployment.storage_, tx, &snapshot_cancelled_, &outcome);
        if (published_root) *published_root = true;
        previous = existing_root;
        std::lock_guard lock(checkpoint_->mutex_);
        checkpoint_->published_ = record.point_.index_;
      }
    }
    if (previous != 0) workspace_retirer_->Enqueue(previous);
  } catch (...) {
    if (outcome != CheckpointSubmitOutcome::NotCommitted && published_root) *published_root = true;
    if (outcome == CheckpointSubmitOutcome::NotCommitted) workspace_retirer_->Enqueue(candidate->Space());
    throw;
  }
  return candidate;
}

auto BusTubRaftStateMachine::SupportsSharedSnapshot(const NodeStorage &storage, uint64_t index) const -> bool {
  return index != 0 && page_deployment_ && page_deployment_->storage_.get() == &storage && checkpoint_ != nullptr;
}

auto BusTubRaftStateMachine::CaptureSharedSnapshot(NodeStorage &storage, uint64_t index, uint64_t term)
    -> SharedSnapshotWriter {
  if (index == 0 || !page_deployment_ || page_deployment_->storage_.get() != &storage || !checkpoint_) return {};
  auto captured = CaptureCheckpoint(index, term, true);
  return [this, captured = std::move(captured)](NodeStorage &storage, const ObjectKey &destination, uint64_t limit) {
    return WriteCapturedSnapshot(*captured, storage, destination, limit);
  };
}
auto BusTubRaftStateMachine::WriteSharedSnapshot(NodeStorage &storage, const ObjectKey &destination, uint64_t index,
                                                 uint64_t term, uint64_t limit) -> std::optional<SharedSnapshotResult> {
  auto writer = CaptureSharedSnapshot(storage, index, term);
  if (!writer) return std::nullopt;
  return writer(storage, destination, limit);
}
auto BusTubRaftStateMachine::WriteCapturedSnapshot(CapturedCheckpoint &captured, NodeStorage &storage,
                                                   const ObjectKey &destination, uint64_t limit) -> SharedSnapshotResult {
  std::lock_guard checkpoint_lock(checkpoint_build_mutex_);
  const auto &options = page_deployment_->pages_;
  bool published_root = false;
  auto frozen = BuildCheckpoint(captured, true, &published_root);
  const auto space = frozen->Space();
  struct NonRootCandidateGuard {
    std::shared_ptr<WorkspaceRetirer> retirer_;
    uint64_t space_;
    bool armed_;
    ~NonRootCandidateGuard() {
      if (armed_ && retirer_) retirer_->Enqueue(space_);
    }
  } retire_guard{workspace_retirer_, space, !published_root};
  const auto &record = captured.record_;
  const auto index = record.point_.index_;
  const auto highwater = frozen->SealedPageCount();
  // BuildCheckpoint sealed these objects and gave them durable references.
  // checkpoint_build_mutex_ excludes every root replacement/retire until this
  // synchronous export finishes; installation only swaps the active workspace.
  // Keep logical page IDs, not a capture or a B version across export batches.
  std::vector<page_id_t> pages;
  raft_snapshot_progress_.Store(SnapshotPhase::ExportEnum, index);
  // Enumerate mapped ranges, not every historical page ID in a sparse space.
  for (uint64_t number = 1; number <= (highwater + options.pages_per_object_ - 1) / options.pages_per_object_;
       ++number) {
    const ObjectKey source{space, number};
    const auto size = RetrySnapshotRead(storage, snapshot_cancelled_, [&] {
      return storage.Objects().Describe(source).size_;
    });
    for (uint64_t offset = 0; offset < size;) {
      const auto ranges = RetrySnapshotRead(storage, snapshot_cancelled_, [&] {
        return storage.Objects().Resolve(source, offset, size - offset);
      });
      if (ranges.spans_.empty()) throw std::runtime_error("checkpoint mapping made no progress");
      for (const auto &span : ranges.spans_) {
        if (!span.data_) continue;
        for (auto local = span.offset_ / BUSTUB_PAGE_SIZE;
             local < (span.offset_ + span.size_ + BUSTUB_PAGE_SIZE - 1) / BUSTUB_PAGE_SIZE; ++local) {
          const auto page = (number - 1) * options.pages_per_object_ + local;
          if (page >= highwater || (!pages.empty() && pages.back() == static_cast<page_id_t>(page))) continue;
          if (pages.size() >= page_deployment_->cache_.arena_bytes_ / sizeof(page_id_t))
            throw std::runtime_error("shared snapshot page directory exceeds budget");
          pages.push_back(static_cast<page_id_t>(page));
        }
      }
      offset = ranges.spans_.back().offset_ + ranges.spans_.back().size_;
    }
  }
  const auto header_size = PageSnapshotHeaderSize(pages.size(), record.catalog_.size(), record.sessions_.size());
  const auto size = header_size + uint64_t{pages.size()} * BUSTUB_PAGE_SIZE;
  if (size > std::min(limit, BusTubSnapshotBundleCodec::MAX_STREAM_BUNDLE_BYTES)) {
    throw std::runtime_error("shared snapshot body budget exceeded");
  }
  ByteWriter header;
  header.PutBytes(PAGE_SNAPSHOT_MAGIC.data(), PAGE_SNAPSHOT_MAGIC.size());
  header.PutU32(1);  // Current native TablePage representation, distinct from canonical bundles.
  header.PutU32(BUSTUB_PAGE_SIZE);
  header.PutU64(index);
  header.PutU64(highwater);
  header.PutU64(pages.size());
  header.PutU64(record.catalog_.size());
  header.PutU64(record.sessions_.size());
  for (const auto page : pages) header.PutU32(static_cast<uint32_t>(page));
  header.PutBytes(record.catalog_);
  header.PutBytes(record.sessions_);
  auto bytes = header.Take();
  bytes.resize(header_size - sizeof(uint32_t), std::byte{0});
  const auto header_crc =
      Crc32cExtend(0, bytes.data() + PAGE_SNAPSHOT_MAGIC.size(), bytes.size() - PAGE_SNAPSHOT_MAGIC.size());
  uint32_t crc = 0;
  raft_snapshot_progress_.Store(SnapshotPhase::ExportCrc, index);
  for (const auto page : pages) {
    auto read = RetrySnapshotRead(storage, snapshot_cancelled_, [&] {
      return storage.ReadObject(storage.Objects(), {space, 1 + static_cast<uint64_t>(page) / options.pages_per_object_},
                                 (page % options.pages_per_object_) * uint64_t{BUSTUB_PAGE_SIZE}, BUSTUB_PAGE_SIZE);
    });
    read.Wait();
    std::array<std::byte, BUSTUB_PAGE_SIZE> body;
    read.CopyTo(body.data(), body.size());
    crc = Crc32cExtend(crc, body.data(), body.size());
  }
  ByteWriter checksum;
  checksum.PutU32(Crc32cCombine(header_crc, crc, uint64_t{pages.size()} * BUSTUB_PAGE_SIZE));
  bytes.insert(bytes.end(), checksum.Data().begin(), checksum.Data().end());
  // Finish the header while the object ends at the header. Common's allocation
  // rounding must not pre-map the later page stream, even when its unit exceeds
  // BUSTUB_PAGE_SIZE. No writes touch this object after sharing its page ranges.
  ObjectTransaction tx;
  for (uint64_t offset = 0; offset < bytes.size();) {
    const auto take = std::min<uint64_t>(storage.PageIO().max_write_bytes_, bytes.size() - offset);
    tx = {{{ObjectOperation::Write,
            destination,
            offset,
            ObjectSizeMode::Variable,
            {bytes.begin() + offset, bytes.begin() + offset + take}}},
          {}};
    tx.objects_.front().common_only_ = true;
    SubmitCheckpoint(storage, tx, &snapshot_cancelled_);
    offset += take;
  }
  tx = {{{ObjectOperation::Resize, destination, size, ObjectSizeMode::Variable, {}}}, {}};
  SubmitCheckpoint(storage, tx, &snapshot_cancelled_);
  raft_snapshot_progress_.Store(SnapshotPhase::ExportShare, index);
  for (size_t i = 0; i < pages.size();) {
    const auto page = static_cast<uint64_t>(pages[i]);
    size_t end = i + 1;
    while (end < pages.size() && static_cast<uint64_t>(pages[end]) == page + end - i &&
           static_cast<uint64_t>(pages[end]) / options.pages_per_object_ == page / options.pages_per_object_)
      ++end;
    storage.ShareObjectRangeBatched([&storage] { return storage.Objects(); },
                                    {space, 1 + page / options.pages_per_object_}, destination,
                                    (page % options.pages_per_object_) * BUSTUB_PAGE_SIZE, (end - i) * BUSTUB_PAGE_SIZE,
                                    header_size + i * BUSTUB_PAGE_SIZE, &snapshot_cancelled_);
    i = end;
  }
  // NonRootCandidateGuard enqueues non-root workspaces on normal or exception exit.
  // Raft snapshot publication happens in RaftNode::FinishSnapshotCapture().
  raft_snapshot_progress_.Store(SnapshotPhase::ExportDone, index);
  return SharedSnapshotResult{size, Crc32cCombine(Crc32c(bytes), crc, uint64_t{pages.size()} * BUSTUB_PAGE_SIZE)};
}

auto BusTubRaftStateMachine::BuildSnapshotState(const SnapshotInput &payload, uint64_t index,
                                                const std::filesystem::path &directory)
    -> std::unique_ptr<WorkingState> {
  const auto directory_info = [&] {
    try {
      return ReadPageSnapshotDirectory(payload, index);
    } catch (const PageSnapshotFormatError &error) {
      throw SnapshotProtocolError(error.what());
    }
  }();
  if (!directory_info) {
    const auto bundle = BusTubSnapshotBundleCodec::Read(payload);
    if (bundle.last_included_index_ != index || index >= TXN_START_ID) {
      throw SnapshotProtocolError("BusTub streamed snapshot bundle index mismatch");
    }
    return BuildWorkingState(bundle, directory);
  }
  const auto &pages = directory_info->pages_;
  const auto header_size = directory_info->header_size_, highwater = directory_info->highwater_;
  const auto catalog_size = directory_info->catalog_size_, session_size = directory_info->session_size_;
  const auto checksum_bytes = payload.Read(header_size - 4, 4);
  ByteReader checksum(checksum_bytes);
  const auto header_crc = ChecksumSlice(payload.Slice(PAGE_SNAPSHOT_MAGIC.size(), header_size - 12));
  const auto expected_crc = checksum.ReadU32();
  auto body_crc = header_crc;
  const auto catalog = payload.Read(PAGE_SNAPSHOT_FIXED + pages.size() * sizeof(uint32_t), catalog_size);
  const auto sessions =
      payload.Read(PAGE_SNAPSHOT_FIXED + pages.size() * sizeof(uint32_t) + catalog_size, session_size);
  storage_->RemoveTree(directory);
  storage_->CreateDirectories(directory);
  auto state = std::make_unique<WorkingState>();
  state->retirer_ = workspace_retirer_;
  if (page_deployment_) {
    state->object_pages_ = ObjectPageStorage::Create(page_deployment_->storage_, page_deployment_->pages_);
    state->buffer_pool_manager_ =
        std::make_unique<BufferPoolManager>(buffer_pool_size_, state->object_pages_, page_deployment_->cache_);
  } else {
    state->disk_manager_ = std::make_unique<DiskManager>(directory / "db.bustub");
    state->buffer_pool_manager_ = std::make_unique<BufferPoolManager>(buffer_pool_size_, state->disk_manager_.get());
  }
  state->buffer_pool_manager_->SetNextPageIdForRecovery(static_cast<page_id_t>(highwater));
  for (size_t i = 0; i < pages.size(); ++i) {
    auto guard = std::make_shared<WritePageGuard>(state->buffer_pool_manager_->WritePage(pages[i]));
    auto *data = reinterpret_cast<std::byte *>(guard->GetDataMut());
    payload.ReadInto(header_size + i * BUSTUB_PAGE_SIZE, data, BUSTUB_PAGE_SIZE, guard);
    body_crc = Crc32cExtend(body_crc, data, BUSTUB_PAGE_SIZE);
  }
  if (body_crc != expected_crc) throw SnapshotProtocolError("page snapshot checksum mismatch");
  return FinishWorkingState(std::move(state), index, catalog, sessions, false);
}

auto BusTubSnapshotBundleCodec::Encode(const BusTubSnapshotBundleV1 &bundle) -> std::vector<std::byte> {
  ByteWriter body;
  body.PutU32(FORMAT_VERSION);
  body.PutU64(bundle.last_included_index_);
  PutBlob(&body, bundle.database_);
  PutBlob(&body, bundle.catalog_);
  PutBlob(&body, bundle.sessions_);
  if (body.Data().size() > MAX_IN_MEMORY_BUNDLE_BYTES - BUNDLE_MAGIC.size() - sizeof(uint32_t)) {
    throw std::runtime_error("BusTub snapshot bundle exceeds its in-memory compatibility limit");
  }
  return EncodeChecksummedFrame(BUNDLE_MAGIC.data(), BUNDLE_MAGIC.size(), body.Data(),
                                MAX_IN_MEMORY_BUNDLE_BYTES - BUNDLE_MAGIC.size() - sizeof(uint32_t),
                                "BusTub snapshot bundle");
}

auto BusTubSnapshotBundleCodec::Decode(const std::vector<std::byte> &bytes) -> BusTubSnapshotBundleV1 {
  if (bytes.size() < BUNDLE_MAGIC.size() + sizeof(uint32_t) * 2 + sizeof(uint64_t) * 4 ||
      bytes.size() > MAX_IN_MEMORY_BUNDLE_BYTES) {
    throw std::runtime_error("invalid BusTub snapshot bundle size");
  }
  const auto body_bytes = DecodeChecksummedFrame(BUNDLE_MAGIC.data(), BUNDLE_MAGIC.size(), bytes,
                                                 MAX_IN_MEMORY_BUNDLE_BYTES - BUNDLE_MAGIC.size() - sizeof(uint32_t),
                                                 "BusTub snapshot bundle");
  ByteReader body(body_bytes);
  if (body.ReadU32() != FORMAT_VERSION) {
    throw std::runtime_error("unsupported BusTub snapshot bundle version");
  }
  BusTubSnapshotBundleV1 bundle;
  bundle.last_included_index_ = body.ReadU64();
  bundle.database_ = ReadBlob(&body);
  bundle.catalog_ = ReadBlob(&body);
  bundle.sessions_ = ReadBlob(&body);
  if (!body.Empty() || Encode(bundle) != bytes) {
    throw std::runtime_error("non-canonical BusTub snapshot bundle");
  }
  return bundle;
}

void BusTubSnapshotBundleCodec::Write(uint64_t last_included_index, const CanonicalSnapshotPaths &paths,
                                      const SnapshotAppend &append, DurableStorage *storage) {
  if (storage == nullptr || !append || last_included_index >= TXN_START_ID) {
    throw std::runtime_error("invalid streamed BusTub snapshot bundle target");
  }
  const auto database = FileSnapshotInput({paths.database_file_, 0, storage->FileSize(paths.database_file_)},
                                          std::shared_ptr<DurableStorage>(storage, [](DurableStorage *) {}));
  const auto catalog = FileSnapshotInput({paths.catalog_file_, 0, storage->FileSize(paths.catalog_file_)},
                                         std::shared_ptr<DurableStorage>(storage, [](DurableStorage *) {}));
  const auto sessions = FileSnapshotInput({paths.session_file_, 0, storage->FileSize(paths.session_file_)},
                                          std::shared_ptr<DurableStorage>(storage, [](DurableStorage *) {}));
  const auto framing_bytes = BUNDLE_MAGIC.size() + sizeof(uint32_t) * 2 + sizeof(uint64_t) * 4;
  if (database.size_ > MAX_STREAM_BUNDLE_BYTES || catalog.size_ > CatalogSnapshotCodec::MAX_CATALOG_BYTES ||
      sessions.size_ > 64U * 1024U * 1024U ||
      database.size_ + catalog.size_ + sessions.size_ > MAX_STREAM_BUNDLE_BYTES - framing_bytes) {
    throw std::runtime_error("streamed BusTub snapshot bundle exceeds its limit");
  }

  ByteWriter prefix;
  prefix.PutBytes(BUNDLE_MAGIC.data(), BUNDLE_MAGIC.size());
  ByteWriter body_header;
  body_header.PutU32(FORMAT_VERSION);
  body_header.PutU64(last_included_index);
  body_header.PutU64(database.size_);
  prefix.PutBytes(body_header.Data());
  append(prefix.Data());
  uint32_t checksum = Crc32c(body_header.Data());
  checksum = AppendSlice(database, append, checksum);

  ByteWriter catalog_size;
  catalog_size.PutU64(catalog.size_);
  append(catalog_size.Data());
  checksum = Crc32cExtend(checksum, catalog_size.Data().data(), catalog_size.Data().size());
  checksum = AppendSlice(catalog, append, checksum);

  ByteWriter session_size;
  session_size.PutU64(sessions.size_);
  append(session_size.Data());
  checksum = Crc32cExtend(checksum, session_size.Data().data(), session_size.Data().size());
  checksum = AppendSlice(sessions, append, checksum);

  ByteWriter trailer;
  trailer.PutU32(checksum);
  append(trailer.Data());
}

auto BusTubSnapshotBundleCodec::Read(const SnapshotInput &payload) -> BusTubSnapshotBundleView {
  constexpr uint64_t fixed_bytes = BUNDLE_MAGIC.size() + sizeof(uint32_t) * 2 + sizeof(uint64_t) * 4;
  const auto payload_range = StorageByteRange::Create(payload.offset_, payload.size_);
  if (!payload_range.has_value() || payload.size_ < fixed_bytes || payload.size_ > MAX_STREAM_BUNDLE_BYTES) {
    throw SnapshotProtocolError("invalid streamed BusTub snapshot bundle size");
  }
  const auto slice_at = [&](uint64_t offset, uint64_t size) -> SnapshotInput {
    const auto range = payload_range->Subrange(offset, size);
    if (!range.has_value()) {
      throw SnapshotProtocolError("file range exceeds streamed BusTub snapshot bundle");
    }
    return payload.Slice(offset, size);
  };
  auto read_u64 = [&](uint64_t offset) {
    const auto bytes = ReadExact(slice_at(offset, sizeof(uint64_t)), sizeof(uint64_t), "snapshot bundle length");
    ByteReader reader(bytes);
    return reader.ReadU64();
  };
  const auto first =
      ReadExact(slice_at(0, BUNDLE_MAGIC.size() + 20), BUNDLE_MAGIC.size() + 20, "snapshot bundle header");
  ByteReader header(first);
  if (header.ReadBytes(BUNDLE_MAGIC.size()) != std::vector<std::byte>(BUNDLE_MAGIC.begin(), BUNDLE_MAGIC.end()) ||
      header.ReadU32() != FORMAT_VERSION) {
    throw SnapshotProtocolError("unsupported streamed BusTub snapshot bundle");
  }
  BusTubSnapshotBundleView result{};
  result.last_included_index_ = header.ReadU64();
  const auto database_size = header.ReadU64();
  uint64_t cursor = first.size();
  result.database_ = slice_at(cursor, database_size);
  cursor += database_size;
  const auto catalog_size = read_u64(cursor);
  cursor += sizeof(uint64_t);
  if (catalog_size > CatalogSnapshotCodec::MAX_CATALOG_BYTES) {
    throw SnapshotProtocolError("catalog file exceeds streamed snapshot bundle");
  }
  result.catalog_ = slice_at(cursor, catalog_size);
  cursor += catalog_size;
  const auto session_size = read_u64(cursor);
  cursor += sizeof(uint64_t);
  if (session_size > 64U * 1024U * 1024U) {
    throw SnapshotProtocolError("session file exceeds streamed snapshot bundle");
  }
  result.sessions_ = slice_at(cursor, session_size);
  cursor += session_size;
  if (payload.size_ - cursor != sizeof(uint32_t)) {
    throw SnapshotProtocolError("session file exceeds streamed snapshot bundle");
  }

  const auto protected_body = slice_at(BUNDLE_MAGIC.size(), payload.size_ - BUNDLE_MAGIC.size() - sizeof(uint32_t));
  const auto expected_bytes =
      ReadExact(slice_at(cursor, sizeof(uint32_t)), sizeof(uint32_t), "snapshot bundle checksum");
  ByteReader expected(expected_bytes);
  if (ChecksumSlice(protected_body) != expected.ReadU32()) {
    throw SnapshotProtocolError("streamed BusTub snapshot bundle checksum mismatch");
  }
  return result;
}

void BusTubSnapshotBundleCodec::EncodeFiles(uint64_t index, const CanonicalSnapshotPaths &paths,
                                            const std::filesystem::path &output, DurableStorage *storage) {
  storage->WriteFile(output, {});
  Write(
      index, paths, [&](const auto &bytes) { storage->AppendFile(output, bytes); }, storage);
}
auto BusTubSnapshotBundleCodec::DecodeFile(const DurableFileSlice &payload, DurableStorage *storage)
    -> BusTubSnapshotBundleFileView {
  auto view = Read(FileSnapshotInput(payload, std::shared_ptr<DurableStorage>(storage, [](DurableStorage *) {})));
  return {view.last_included_index_,
          {payload.path_, view.database_.offset_, view.database_.size_},
          {payload.path_, view.catalog_.offset_, view.catalog_.size_},
          {payload.path_, view.sessions_.offset_, view.sessions_.size_}};
}

auto BusTubRaftStateMachine::Open(NodeDirectory *node_directory, std::shared_ptr<DurableStorage> storage,
                                  size_t buffer_pool_size) -> std::shared_ptr<BusTubRaftStateMachine> {
  if (node_directory == nullptr || buffer_pool_size == 0) {
    throw std::runtime_error("invalid BusTub Raft state-machine configuration");
  }
  if (storage == nullptr) {
    storage = std::make_shared<PosixDurableStorage>();
  }
  auto result = std::shared_ptr<BusTubRaftStateMachine>(
      new BusTubRaftStateMachine(node_directory, std::move(storage), buffer_pool_size));
  result->InitializeEmpty();
  return result;
}

auto BusTubRaftStateMachine::OpenObjectPages(NodeDirectory *directory, std::shared_ptr<DurableStorage> storage,
                                             size_t frames, ObjectPageDeployment deployment)
    -> std::shared_ptr<BusTubRaftStateMachine> {
  if (!directory || !storage || frames == 0 || !deployment.storage_) {
    throw std::invalid_argument("invalid object page deployment");
  }
  auto result =
      std::shared_ptr<BusTubRaftStateMachine>(new BusTubRaftStateMachine(directory, std::move(storage), frames));
  deployment.cache_.memory_budget_ = deployment.storage_->MemoryBudget();
  result->workspace_retirer_ = std::make_shared<WorkspaceRetirer>(deployment.storage_, deployment.pages_);
  result->page_deployment_ = std::move(deployment);
  if (result->page_deployment_->storage_->SupportsObjectSharing()) {
    result->OpenLocalCheckpoint();
    result->checkpoint_ = std::make_unique<CheckpointWorker>(
        result.get(), result->recovered_point_ ? result->recovered_point_->index_ : 0);
  } else {
    ObjectPageStorage::RetireAbandoned(result->page_deployment_->storage_, result->page_deployment_->pages_);
    result->InitializeEmpty();
  }
  return result;
}

BusTubRaftStateMachine::BusTubRaftStateMachine(NodeDirectory *node_directory, std::shared_ptr<DurableStorage> storage,
                                               size_t buffer_pool_size)
    : node_directory_(node_directory),
      storage_(std::move(storage)),
      buffer_pool_size_(buffer_pool_size),
      runtime_directory_(node_directory_->WorkingDirectory() / "bustub-raft-fsm") {
  sort_options_.temp_dir_ = node_directory_->TempDirectory();
  storage_->CreateDirectories(sort_options_.temp_dir_);
}

void BusTubRaftStateMachine::SetSortOptions(SortOptions options) {
  std::lock_guard lifecycle(lifecycle_mutex_);
  if (options.temp_dir_.empty()) {
    options.temp_dir_ = node_directory_->TempDirectory();
  }
  sort_options_ = std::move(options);
}

auto BusTubRaftStateMachine::MakeExecutorContext(Transaction *transaction) const -> std::unique_ptr<ExecutorContext> {
  auto context = std::make_unique<ExecutorContext>(transaction, state_->catalog_.get(),
                                                   state_->buffer_pool_manager_.get(),
                                                   state_->transaction_manager_.get(), nullptr, false);
  context->SetSortOptions(sort_options_);
  return context;
}

void BusTubRaftStateMachine::InitializeEmpty() {
  storage_->RemoveTree(runtime_directory_);
  storage_->CreateDirectories(runtime_directory_);
  active_directory_ = runtime_directory_ / GenerationName(next_generation_++);
  storage_->CreateDirectories(active_directory_);
  auto state = std::make_unique<WorkingState>();
  state->retirer_ = workspace_retirer_;
  if (page_deployment_) {
    state->object_pages_ = ObjectPageStorage::Create(page_deployment_->storage_, page_deployment_->pages_);
    state->buffer_pool_manager_ =
        std::make_unique<BufferPoolManager>(buffer_pool_size_, state->object_pages_, page_deployment_->cache_);
  } else {
    state->disk_manager_ = std::make_unique<DiskManager>(active_directory_ / "db.bustub");
    state->buffer_pool_manager_ = std::make_unique<BufferPoolManager>(buffer_pool_size_, state->disk_manager_.get());
  }
  state->catalog_ = std::make_unique<Catalog>(state->buffer_pool_manager_.get(), nullptr, nullptr);
  state->sessions_ = std::make_unique<SessionTable>();
  state->transaction_manager_ = std::make_unique<TransactionManager>();
  state->transaction_manager_->catalog_ = state->catalog_.get();
  state->execution_engine_ = std::make_unique<ExecutionEngine>(
      state->buffer_pool_manager_.get(), state->transaction_manager_.get(), state->catalog_.get());
  fsm_ = std::make_unique<BusTubStateMachine>(state->catalog_.get(), state->sessions_.get(), &visibility_, 0);
  state_ = std::move(state);
}

void BusTubRaftStateMachine::ValidateProposalPayload(EntryType type, const std::vector<std::byte> &payload) const {
  if (type != EntryType::COMMAND_BATCH) {
    throw std::runtime_error("unsupported proposal type for BusTub state machine");
  }
  ValidateProposal(CommandBatchCodec::Decode(payload));
}

void BusTubRaftStateMachine::Apply(const ReplicatedLogEntry &entry) {
  std::lock_guard lifecycle(lifecycle_mutex_);
  fsm_->Apply(entry);
  applied_term_ = entry.term_;
}

auto BusTubRaftStateMachine::LastApplied() const -> uint64_t {
  std::lock_guard lifecycle(lifecycle_mutex_);
  return fsm_->LastApplied();
}

void BusTubRaftStateMachine::WriteSnapshot(const SnapshotAppend &append) const {
  std::filesystem::path capture_directory;
  uint64_t snapshot_index = 0;
  {
    std::lock_guard lifecycle(lifecycle_mutex_);
    auto exclusive = visibility_.LockExclusive();
    if (fsm_->IsStopped()) {
      throw std::runtime_error("cannot capture snapshot from a fail-stopped state machine");
    }
    snapshot_index = fsm_->LastApplied();
    capture_directory =
        runtime_directory_ / ("capture-" + std::to_string(snapshot_index) + "-" + std::to_string(next_generation_++));
    storage_->RemoveTree(capture_directory);
    state_->sessions_->ValidateSnapshotBoundary(snapshot_index);
    CanonicalSnapshotBuilder::BuildUnsynced(
        *state_->catalog_, *state_->sessions_,
        {capture_directory / "db.bustub", capture_directory / "catalog.bin", capture_directory / "session.bin"},
        storage_.get(), buffer_pool_size_);
  }
  try {
    BusTubSnapshotBundleCodec::Write(
        snapshot_index,
        {capture_directory / "db.bustub", capture_directory / "catalog.bin", capture_directory / "session.bin"}, append,
        storage_.get());
    storage_->RemoveTree(capture_directory);
  } catch (...) {
    storage_->RemoveTree(capture_directory);
    throw;
  }
}

void BusTubRaftStateMachine::CreateSnapshotFile(const std::filesystem::path &path) const {
  storage_->WriteFile(path, {});
  WriteSnapshot([&](const auto &bytes) { storage_->AppendFile(path, bytes); });
}
void BusTubRaftStateMachine::ValidateSnapshotFile(const DurableFileSlice &payload, uint64_t index) {
  ValidateSnapshot(FileSnapshotInput(payload, storage_), index);
}
void BusTubRaftStateMachine::InstallSnapshotFile(const DurableFileSlice &payload, uint64_t index) {
  LoadSnapshot(FileSnapshotInput(payload, storage_), index);
}

auto BusTubRaftStateMachine::OpenWorkingState(uint64_t last_included_index, const std::vector<std::byte> &catalog_bytes,
                                              const std::vector<std::byte> &session_bytes,
                                              const std::filesystem::path &directory) -> std::unique_ptr<WorkingState> {
  auto state = std::make_unique<WorkingState>();
  state->retirer_ = workspace_retirer_;
  if (page_deployment_) {
    state->object_pages_ = ObjectPageStorage::Create(page_deployment_->storage_, page_deployment_->pages_);
    state->buffer_pool_manager_ =
        std::make_unique<BufferPoolManager>(buffer_pool_size_, state->object_pages_, page_deployment_->cache_);
    const auto file = directory / "db.bustub";
    const auto size = storage_->FileSize(file);
    if (size % BUSTUB_PAGE_SIZE != 0 || size / BUSTUB_PAGE_SIZE > INT32_MAX) {
      throw std::runtime_error("snapshot database page geometry is invalid");
    }
    state->buffer_pool_manager_->SetNextPageIdForRecovery(size / BUSTUB_PAGE_SIZE);
    for (uint64_t page = 0; page < size / BUSTUB_PAGE_SIZE; ++page) {
      auto guard = state->buffer_pool_manager_->WritePage(page);
      const auto bytes = storage_->ReadFileRange(file, page * BUSTUB_PAGE_SIZE, BUSTUB_PAGE_SIZE);
      if (bytes.size() != BUSTUB_PAGE_SIZE) {
        throw std::runtime_error("short snapshot database page");
      }
      std::memcpy(guard.GetDataMut(), bytes.data(), bytes.size());
    }
  } else {
    state->disk_manager_ = std::make_unique<DiskManager>(directory / "db.bustub");
    state->buffer_pool_manager_ = std::make_unique<BufferPoolManager>(buffer_pool_size_, state->disk_manager_.get());
  }
  return FinishWorkingState(std::move(state), last_included_index, catalog_bytes, session_bytes, true);
}
auto BusTubRaftStateMachine::FinishWorkingState(std::unique_ptr<WorkingState> state, uint64_t last_included_index,
                                                const std::vector<std::byte> &catalog_bytes,
                                                const std::vector<std::byte> &session_bytes, bool canonical)
    -> std::unique_ptr<WorkingState> {
  auto sessions = std::make_unique<SessionTable>();
  // Only these in-memory decoders/validators consume untrusted input. Restore
  // below reads/writes local pages and must preserve storage exception types.
  const auto catalog_snapshot = [&] {
    try {
      auto decoded = CatalogSnapshotCodec::Decode(catalog_bytes);
      ValidateReplicatedCatalogV1(decoded);
      SessionSnapshotCodec::DecodeInto(session_bytes, sessions.get());
      sessions->ValidateSnapshotBoundary(last_included_index);
      return decoded;
    } catch (const std::runtime_error &error) {
      throw SnapshotProtocolError(error.what());
    }
  }();
  state->catalog_ = std::make_unique<Catalog>(state->buffer_pool_manager_.get(), nullptr, nullptr);
  CatalogSnapshotCodec::Restore(
      catalog_snapshot, state->catalog_.get(), state->buffer_pool_manager_.get(), nullptr,
      [canonical, last_included_index](const TupleMeta &meta) {
        if ((canonical && meta.is_deleted_) || meta.ts_ < 0 || static_cast<uint64_t>(meta.ts_) > last_included_index)
          throw SnapshotProtocolError("BusTub snapshot row timestamp exceeds its included index");
      });
  state->sessions_ = std::move(sessions);
  state->transaction_manager_ = std::make_unique<TransactionManager>();
  state->transaction_manager_->catalog_ = state->catalog_.get();
  state->execution_engine_ = std::make_unique<ExecutionEngine>(
      state->buffer_pool_manager_.get(), state->transaction_manager_.get(), state->catalog_.get());
  return state;
}

auto BusTubRaftStateMachine::BuildWorkingState(const BusTubSnapshotBundleView &bundle,
                                               const std::filesystem::path &directory)
    -> std::unique_ptr<WorkingState> {
  if (bundle.database_.size_ % BUSTUB_PAGE_SIZE != 0 || bundle.database_.size_ / BUSTUB_PAGE_SIZE > INT32_MAX)
    throw SnapshotProtocolError("snapshot database page geometry is invalid");
  storage_->RemoveTree(directory);
  storage_->CreateDirectories(directory);
  CopySlice(storage_.get(), bundle.database_, directory / "db.bustub");
  const auto catalog = ReadExact(bundle.catalog_, CatalogSnapshotCodec::MAX_CATALOG_BYTES, "catalog snapshot");
  const auto sessions = ReadExact(bundle.sessions_, 64U * 1024U * 1024U, "session snapshot");
  return OpenWorkingState(bundle.last_included_index_, catalog, sessions, directory);
}

struct BusTubRaftStateMachine::Prepared : PreparedSnapshot {
  BusTubRaftStateMachine &owner_;
  std::filesystem::path directory_;
  std::shared_ptr<WorkingState> state_;
  std::unique_ptr<BusTubStateMachine> fsm_;
  Prepared(BusTubRaftStateMachine &owner, std::filesystem::path directory, std::unique_ptr<WorkingState> state,
           uint64_t index)
      : owner_(owner),
        directory_(std::move(directory)),
        state_(std::move(state)),
        fsm_(std::make_unique<BusTubStateMachine>(state_->catalog_.get(), state_->sessions_.get(), &owner.visibility_,
                                                  index)) {}
  ~Prepared() override {
    fsm_.reset();
    state_.reset();
    if (!directory_.empty()) {
      try {
        owner_.storage_->RemoveTree(directory_);
      } catch (const std::exception &e) {
        LOG_ERROR("snapshot candidate cleanup deferred: %s", e.what());
      }
    }
  }
  void Install() override {
    // All allocations and reconstruction happened before Raft publication.
    // Exchange ownership under visibility protection, destroy old state outside.
    {
      std::lock_guard lifecycle(owner_.lifecycle_mutex_);
      auto exclusive = owner_.visibility_.LockExclusive();
      owner_.fsm_.swap(fsm_);
      owner_.state_.swap(state_);
      owner_.active_directory_.swap(directory_);
      owner_.recovered_point_.reset();
      owner_.applied_term_ = 0;
    }
  }
};

auto BusTubRaftStateMachine::PrepareSnapshot(const SnapshotInput &payload, uint64_t index)
    -> std::unique_ptr<PreparedSnapshot> {
  std::filesystem::path directory;
  {
    std::lock_guard lifecycle(lifecycle_mutex_);
    directory = runtime_directory_ / GenerationName(next_generation_++);
  }
  try {
    auto state = BuildSnapshotState(payload, index, directory);
    return std::make_unique<Prepared>(*this, directory, std::move(state), index);
  } catch (...) {
    storage_->RemoveTree(directory);
    throw;
  }
}
void BusTubRaftStateMachine::ValidateSnapshot(const SnapshotInput &payload, uint64_t index) {
  auto candidate = PrepareSnapshot(payload, index);
}
void BusTubRaftStateMachine::LoadSnapshot(const SnapshotInput &payload, uint64_t index) {
  auto candidate = PrepareSnapshot(payload, index);
  candidate->Install();
}

namespace {
struct ShortRead {
  TransactionManager *manager_;
  Transaction *transaction_;
  ~ShortRead() { manager_->ReleaseRead(transaction_); }
};
}  // namespace

auto BusTubRaftStateMachine::AnalyzeSql(const std::string &sql, uint64_t client, uint64_t request,
                                        const RequestFingerprintV1 &fingerprint) const -> SqlWritePlan {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  auto context = MakeExecutorContext(nullptr);
  SqlWritePlan plan;
  try {
    plan = SqlCommandPreparer(context.get()).Analyze(sql, client, request, fingerprint);
  } catch (const Exception &e) {
    if (!IsSqlClientException(e)) throw;
    throw SqlRequestError(e.what());
  }
  plan.workspace_ = state_;
  return plan;
}

auto BusTubRaftStateMachine::PrepareSql(const SqlWritePlan &plan, uint64_t client, uint64_t request,
                                        const RequestFingerprintV1 &fingerprint, size_t command_bytes) const
    -> std::optional<TransactionCommandBatch> {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  if (plan.workspace_.lock().get() != state_.get() || plan.schema_epoch_ != state_->catalog_->GetSchemaEpoch())
    return std::nullopt;
  auto *transaction = state_->transaction_manager_->BeginReadAt(fsm_->PublishedAppliedIndex());
  ShortRead read{state_->transaction_manager_.get(), transaction};
  auto context = MakeExecutorContext(transaction);
  TransactionCommandBatch batch;
  try {
    batch = SqlCommandPreparer(context.get(), command_bytes).Prepare(plan, client, request, fingerprint);
  } catch (const Exception &e) {
    if (!IsSqlClientException(e)) throw;
    throw SqlRequestError(e.what());
  }
  state_->transaction_manager_->EndRead(transaction);
  return batch;
}

auto BusTubRaftStateMachine::PrepareSql(const std::string &sql, uint64_t client_id, uint64_t request_id,
                                        const RequestFingerprintV1 &request_fingerprint) const
    -> TransactionCommandBatch {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  auto *transaction = state_->transaction_manager_->BeginReadAt(fsm_->PublishedAppliedIndex());
  ShortRead read{state_->transaction_manager_.get(), transaction};
  {
    auto context = MakeExecutorContext(transaction);
    auto result = SqlCommandPreparer(context.get()).Prepare(sql, client_id, request_id, request_fingerprint);
    state_->transaction_manager_->EndRead(transaction);
    return result;
  }
}

auto BusTubRaftStateMachine::ClassifyRequest(uint64_t client_id, uint64_t request_id,
                                             const RequestFingerprintV1 &request_fingerprint, bool window) const
    -> RequestDisposition {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  return state_->sessions_->Classify(client_id, request_id, request_fingerprint, window);
}

auto BusTubRaftStateMachine::IndependentProposalPrefix(const std::vector<ReplicatedLogEntry> &entries) const -> size_t {
  std::set<uint64_t> sessions;
  std::set<std::pair<table_oid_t, std::vector<std::byte>>> keys;
  bool catalog = false;
  bool opening = false;
  for (size_t n = 0; n < entries.size(); ++n) {
    if (entries[n].type_ != EntryType::COMMAND_BATCH) return n == 0 ? 1 : n;
    const auto batch = CommandBatchCodec::Decode(entries[n].payload_);
    // Serialize all operations within a session, including ACK/CLOSE and new
    // window admission (which consumes the shared session-count capacity).
    const bool opens =
        batch.format_version_ == 3 && batch.request_id_ == 1 && batch.session_action_ < SessionAction::ACK;
    if (!sessions.insert(batch.client_id_).second || (opens && opening)) return n;
    opening |= opens;
    const bool ddl = std::any_of(batch.commands_.begin(), batch.commands_.end(), [](const auto &command) {
      return std::holds_alternative<CreateTableCommand>(command) || std::holds_alternative<CreateIndexCommand>(command);
    });
    // DDL changes the global schema epoch and OID allocators, even across tables.
    if (n != 0 && (catalog || ddl)) return n;
    catalog |= ddl;
    std::set<std::pair<table_oid_t, std::vector<std::byte>>> own_keys;
    for (const auto &command : batch.commands_) {
      bool conflict = false;
      std::visit(
          [&](const auto &value) {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, InsertRowCommand> || std::is_same_v<T, UpdateRowCommand> ||
                          std::is_same_v<T, DeleteRowCommand>) {
              auto key = std::make_pair(value.table_oid_, value.primary_key_.bytes_);
              conflict = keys.count(key) != 0;
              own_keys.insert(std::move(key));
            }
          },
          command);
      if (conflict) return n;
    }
    keys.insert(own_keys.begin(), own_keys.end());
  }
  return entries.size();
}

void BusTubRaftStateMachine::ValidateProposal(const TransactionCommandBatch &batch) const {
  std::lock_guard lifecycle(lifecycle_mutex_);
  fsm_->ValidateProposal(batch);
}

auto BusTubRaftStateMachine::GetRow(table_oid_t table_oid, const EncodedPrimaryKeyV1 &primary_key) const
    -> std::optional<std::pair<TupleMeta, Tuple>> {
  std::lock_guard lifecycle(lifecycle_mutex_);
  return fsm_->GetRow(table_oid, primary_key);
}

auto BusTubRaftStateMachine::InspectRequest(uint64_t client, uint64_t request, const RequestFingerprintV1 &fingerprint,
                                            bool window) const
    -> std::pair<RequestDisposition, std::vector<std::byte>> {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  const auto disposition = state_->sessions_->Classify(client, request, fingerprint, window);
  return {disposition, disposition == RequestDisposition::RETRY_LAST ? *state_->sessions_->GetResponse(client, request)
                                                                     : std::vector<std::byte>{}};
}
auto BusTubRaftStateMachine::InspectSessionControl(uint64_t client, uint64_t acknowledged, bool close) const
    -> std::pair<bool, uint64_t> {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  return {state_->sessions_->ValidateControl(client, acknowledged, close), fsm_->PublishedAppliedIndex()};
}

auto BusTubRaftStateMachine::GetLastResponse(uint64_t client_id) const -> std::optional<std::vector<std::byte>> {
  std::lock_guard lifecycle(lifecycle_mutex_);
  return fsm_->GetLastResponse(client_id);
}

auto BusTubRaftStateMachine::ExecuteReadSql(const std::string &sql, uint64_t minimum_index) const -> PublishedSqlRead {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  const auto read_timestamp = fsm_->PublishedAppliedIndex();
  if (read_timestamp < minimum_index || read_timestamp >= TXN_START_ID) {
    throw std::runtime_error("read barrier is ahead of the published Raft state");
  }

  try {
    Binder binder(*state_->catalog_);
    binder.ParseAndSave(sql);
    if (binder.statement_nodes_.size() != 1) {
      throw SqlRequestError("V1 read request must contain exactly one statement");
    }
    auto statement = binder.BindStatement(binder.statement_nodes_.front());
    if (statement->type_ != StatementType::SELECT_STATEMENT) {
      throw SqlRequestError("read endpoint accepts only SELECT");
    }
    Planner planner(*state_->catalog_);
    planner.PlanQuery(*statement);
    Optimizer optimizer(*state_->catalog_, false);
    const auto plan = optimizer.Optimize(planner.plan_);

    auto *transaction = state_->transaction_manager_->BeginReadAt(static_cast<timestamp_t>(read_timestamp));
    ShortRead read{state_->transaction_manager_.get(), transaction};
    {
      auto context = MakeExecutorContext(transaction);
      std::vector<Tuple> tuples;
      if (!state_->execution_engine_->Execute(plan, &tuples, transaction, context.get())) {
        throw std::runtime_error("read query execution failed");
      }
      ClientQueryResultV1 result;
      // Execution returns tuples shaped by the optimized root. Optimizer rules may replace a scan and its output
      // layout, so decoding with the pre-optimization planner schema can interpret an inline offset as a varlen length.
      const auto &schema = plan->OutputSchema();
      result.columns_.reserve(schema.GetColumnCount());
      for (const auto &column : schema.GetColumns()) {
        result.columns_.push_back(column.GetName());
      }
      result.rows_.reserve(tuples.size());
      for (const auto &tuple : tuples) {
        std::vector<std::string> row;
        row.reserve(schema.GetColumnCount());
        for (uint32_t column = 0; column < schema.GetColumnCount(); column++) {
          row.push_back(tuple.GetValue(&schema, column).ToString());
        }
        result.rows_.push_back(std::move(row));
      }
      state_->transaction_manager_->EndRead(transaction);
      return {read_timestamp, ClientQueryResultCodec::Encode(result)};
    }
  } catch (const Exception &e) {
    // Optimize may scan TableHeap. Only explicitly typed SQL value errors are
    // translated; storage errors, untyped engine failures and OOM propagate.
    if (!IsSqlClientException(e)) throw;
    throw SqlRequestError(e.what());
  }
}

auto BusTubRaftStateMachine::PublishedAppliedIndex() const -> uint64_t {
  std::lock_guard lifecycle(lifecycle_mutex_);
  return fsm_->PublishedAppliedIndex();
}

auto BusTubRaftStateMachine::CatalogSnapshotForRead() const -> CatalogSnapshot {
  std::lock_guard lifecycle(lifecycle_mutex_);
  auto shared = visibility_.LockShared();
  return CatalogSnapshotCodec::Capture(*state_->catalog_);
}

}  // namespace bustub
