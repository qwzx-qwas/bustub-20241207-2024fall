#include "raft/object_storage.h"

#include <algorithm>
#include <chrono>
#include <map>
#include <stdexcept>
#include <thread>

#include "common/byte_codec.h"
#include "object_log_store.h"

namespace bustub {
namespace {
constexpr uint64_t MAGIC = 0x4253545241465431ULL;
constexpr uint64_t OWNERS = 4;
auto Words(std::initializer_list<uint64_t> words) -> std::vector<std::byte> {
  ByteWriter out;
  for (auto word : words) {
    out.PutU64(word);
  }
  return out.Take();
}
struct InFlightGuard {
  std::atomic<size_t> &commits_;
  std::atomic<size_t> &waits_;
  bool waiting_{false};
  InFlightGuard(std::atomic<size_t> &commits, std::atomic<size_t> &waits) : commits_(commits), waits_(waits) {
    commits_.fetch_add(1);
  }
  void Observe(bool waiting) {
    if (waiting == waiting_) return;
    if (waiting)
      waits_.fetch_add(1);
    else
      waits_.fetch_sub(1);
    waiting_ = waiting;
  }
  ~InFlightGuard() {
    Observe(false);
    commits_.fetch_sub(1);
  }
};
}  // namespace
struct RaftObjectStorage::State {
  std::mutex mutex_;
  std::map<uint64_t, size_t> users_;
  std::map<uint64_t, uint64_t> deferred_retire_;
  std::exception_ptr error_;
};
RaftObjectStorage::RaftObjectStorage(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options)
    : storage_(std::move(storage)), space_(space), options_(options), state_(std::make_shared<State>()) {
  if (!storage_ || space == 0 || options.segment_bytes_ < 64 || options.segment_bytes_ > UINT32_MAX ||
      options.max_owned_objects_ == 0 || options.io_chunk_bytes_ == 0 ||
      options.io_chunk_bytes_ > options.segment_bytes_ || options.max_batch_entries_ == 0 ||
      options.max_batch_entries_ > options.max_log_entries_ || options.max_batch_bytes_ == 0 ||
      options.max_batch_bytes_ > options.max_log_bytes_ || options.max_snapshot_bytes_ == 0) {
    throw std::invalid_argument("invalid Raft object storage configuration");
  }
}
auto RaftObjectStorage::Create(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options)
    -> std::shared_ptr<RaftObjectStorage> {
  auto out = std::shared_ptr<RaftObjectStorage>(new RaftObjectStorage(std::move(storage), space, options));
  if (out->Control(0, 0)) {
    throw std::runtime_error("Raft object namespace already initialized");
  }
  // The fixed root is also the explicit presence marker; Open cannot create it.
  out->Commit({{}, {out->Change(0, 0, Words({MAGIC, 1, 16, options.segment_bytes_}))}});
  return out;
}
auto RaftObjectStorage::Open(std::shared_ptr<NodeStorage> storage, uint64_t space, RaftObjectOptions options)
    -> std::shared_ptr<RaftObjectStorage> {
  auto out = std::shared_ptr<RaftObjectStorage>(new RaftObjectStorage(std::move(storage), space, options));
  const auto root = out->Control(0, 0);
  if (!root) {
    throw std::runtime_error("Raft object namespace is not initialized");
  }
  ByteReader in(*root);
  if (in.ReadU64() != MAGIC || in.ReadU64() != 1) {
    throw std::runtime_error("unknown Raft object format");
  }
  out->next_object_ = in.ReadU64();
  if (in.ReadU64() != options.segment_bytes_ || !in.Empty() || out->next_object_ < 16) {
    throw std::runtime_error("Raft segment layout mismatch");
  }
  // A process restart cancels preparation; published objects have status Live.
  const auto owners = out->Scan(OWNERS);
  if (owners.size() > options.max_owned_objects_) {
    throw std::runtime_error("Raft ownership exceeds configured budget");
  }
  out->owned_objects_ = owners.size();
  for (const auto &e : owners) {
    ByteReader r(e.value_);
    const auto kind = r.ReadU64();
    const auto status = r.ReadU64();
    if (!r.Empty() || kind > 2 || kind == 0 || status > 2) {
      throw std::runtime_error("invalid object owner");
    }
    if (status == 0) {
      out->Commit({{}, {out->Own(e.item_, kind, 2)}});
    }
  }
  return out;
}
void RaftObjectStorage::EnsureIdentity(uint64_t node, const std::string &group, const std::vector<uint64_t> &voters) {
  ByteWriter out;
  out.PutU64(node);
  out.PutString(group);
  out.PutU64(voters.size());
  for (auto voter : voters) {
    out.PutU64(voter);
  }
  auto previous = Control(0, 1);
  if (previous) {
    if (*previous != out.Data()) {
      throw std::runtime_error("Raft object namespace belongs to another member");
    }
    return;
  }
  Commit({{}, {Change(0, 1, out.Take())}});
}
auto RaftObjectStorage::Control(uint64_t owner, uint64_t item) -> std::optional<std::vector<std::byte>> {
  return storage_->Objects().Control(Key(owner), item);
}
auto RaftObjectStorage::Scan(uint64_t owner) -> std::vector<ObjectControlEntry> {
  auto view = storage_->Objects();
  std::vector<ObjectControlEntry> result;
  uint64_t cursor = 0;
  for (;;) {
    auto page = view.Controls(Key(owner), cursor, 1);
    if (page.empty()) {
      return result;
    }
    cursor = page.back().item_ + 1;
    result.push_back(std::move(page.front()));
    if (result.size() > options_.max_owned_objects_ + 1) {
      throw std::runtime_error("Raft control directory exceeds configured budget");
    }
  }
}
auto RaftObjectStorage::Change(uint64_t owner, uint64_t item, std::optional<std::vector<std::byte>> value)
    -> ObjectControlMutation {
  return {Key(owner), item, std::move(value)};
}
void RaftObjectStorage::Check(const std::vector<ObjectControlMutation> &controls) const {
  storage_->CheckControlBatch(controls);
}
void RaftObjectStorage::Commit(ObjectTransaction transaction) {
  for (auto &op : transaction.objects_) op.common_only_ = true;
  {
    std::lock_guard lock(state_->mutex_);
    if (state_->error_) {
      std::rethrow_exception(state_->error_);
    }
  }
  auto submitted = storage_->SubmitObjects(transaction);
  // Full has not consumed transaction. Keep this exact operation while another
  // progress owner holds the bounded lane; S13 executes this wait off the node
  // lock. Never retry an accepted/possibly durable transaction here.
  while (submitted.admission_ == IOAdmission::Full) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    submitted = storage_->SubmitObjects(transaction);
  }
  if (submitted.admission_ != IOAdmission::Accepted)
    throw MetadataError(MetadataErrorCode::NotReady, "Raft object submission stopped");
  submitted.ticket_->Wait();
  const auto result = submitted.ticket_->Result();
  if (result.outcome_ != JournalOutcome::Durable) {
    auto error =
        result.error_ ? result.error_ : std::make_exception_ptr(std::runtime_error("Raft object commit failed"));
    if (result.outcome_ == JournalOutcome::Indeterminate) {
      std::lock_guard lock(state_->mutex_);
      state_->error_ = error;
    }
    std::rethrow_exception(error);
  }
}
auto RaftObjectStorage::HasCandidateBudget() const noexcept -> bool {
  return owned_objects_.load() < options_.max_owned_objects_;
}
void RaftObjectStorage::SetSnapshotQuotaDeferred(bool deferred) noexcept { snapshot_quota_deferred_.store(deferred); }
auto RaftObjectStorage::SnapshotQuotaDeferred() const noexcept -> bool { return snapshot_quota_deferred_.load(); }
void RaftObjectStorage::EnterDraining() {
  std::lock_guard lock(draining_mutex_);
  if (draining_depth_ == UINT32_MAX) throw std::overflow_error("Raft storage draining depth overflow");
  ++draining_depth_;
  draining_flag_.store(true);
}
void RaftObjectStorage::LeaveDraining() {
  std::lock_guard lock(draining_mutex_);
  if (draining_depth_ == 0) throw std::logic_error("unbalanced Raft storage drain");
  if (--draining_depth_ == 0) {
    draining_flag_.store(false);
    relocation_reset_epoch_.fetch_add(1, std::memory_order_release);
  }
}
auto RaftObjectStorage::TryCommitDetailed(ObjectTransaction transaction) -> TrySubmission {
  {
    std::lock_guard lock(state_->mutex_);
    if (state_->error_) return {TryCommitResult::Error, state_->error_};
  }
  if (IsDraining()) return {TryCommitResult::NotAdmitted};
  for (auto &op : transaction.objects_) op.common_only_ = true;
  auto submitted = storage_->SubmitObjects(transaction);
  if (submitted.admission_ == IOAdmission::Stopped) {
    const auto state = storage_->State();
    if (const auto error = state.error_ ? state.error_ : state.object_error_) {
      return {TryCommitResult::Failed, error};
    }
    return {TryCommitResult::NotAdmitted};
  }
  if (submitted.admission_ != IOAdmission::Accepted) return {TryCommitResult::NotAdmitted};
  auto &ticket = *submitted.ticket_;
  InFlightGuard in_flight(in_flight_try_commits_, in_flight_metadata_waits_);
  while (!ticket.WaitFor(std::chrono::milliseconds(1))) {
    in_flight.Observe(ticket.WaitingForMetadataAdmission());
    if (IsDraining()) {
      ticket.Cancel();
      // Cancellation is only a request. An admitted Journal write must reach
      // its actual terminal result before ownership or accounting can change.
      ticket.Wait();
      break;
    }
  }
  const auto result = ticket.Result();
  switch (ticket.Disposition()) {
    case ObjectTransactionDisposition::Durable:
      return {TryCommitResult::Durable};
    case ObjectTransactionDisposition::Yielded:
      return {TryCommitResult::NotAdmitted, result.error_};
    case ObjectTransactionDisposition::SpaceUnavailable:
      return {TryCommitResult::SpaceUnavailable, result.error_};
    case ObjectTransactionDisposition::Failed:
      return {TryCommitResult::Failed,
              result.error_ ? result.error_ : std::make_exception_ptr(std::runtime_error("Raft object commit failed"))};
    case ObjectTransactionDisposition::Indeterminate: {
      const auto error = result.error_
                             ? result.error_
                             : std::make_exception_ptr(std::runtime_error("Raft object commit indeterminate"));
      {
        std::lock_guard lock(state_->mutex_);
        if (!state_->error_) state_->error_ = error;
      }
      return {TryCommitResult::Indeterminate, error};
    }
  }
  return {TryCommitResult::Failed, std::make_exception_ptr(std::runtime_error("Raft object commit failed"))};
}
void RaftObjectStorage::RetireOrDefer(uint64_t object, uint64_t kind) {
  try {
    {
      std::lock_guard lock(state_->mutex_);
      if (state_->error_) return;
      if (IsDraining()) {
        state_->deferred_retire_.emplace(object, kind);
        return;
      }
    }
    const auto sub = TryCommitDetailed({{}, {Own(object, kind, 2)}});
    if (sub.result_ == TryCommitResult::NotAdmitted || sub.result_ == TryCommitResult::SpaceUnavailable) {
      std::lock_guard lock(state_->mutex_);
      state_->deferred_retire_.emplace(object, kind);
    } else if (sub.result_ == TryCommitResult::Failed) {
      std::lock_guard lock(state_->mutex_);
      if (!state_->error_) state_->error_ = sub.error_;
    }
  } catch (...) {
    std::lock_guard lock(state_->mutex_);
    if (!state_->error_) state_->error_ = std::current_exception();
  }
}
auto RaftObjectStorage::Own(uint64_t object, uint64_t kind, uint64_t status) -> ObjectControlMutation {
  return Change(OWNERS, object, Words({kind, status}));
}
auto RaftObjectStorage::Candidate(uint64_t kind, bool cancel_on_drain) -> uint64_t {
  if (cancel_on_drain && IsDraining()) throw ObjectRetryCancelled();
  std::unique_lock lock(allocation_mutex_);
  if (cancel_on_drain) {
    if (IsDraining()) throw ObjectRetryCancelled();
    std::lock_guard state_lock(state_->mutex_);
    if (state_->error_) std::rethrow_exception(state_->error_);
  }
  if (next_object_ == UINT64_MAX) {
    throw std::runtime_error("Raft object identities exhausted");
  }
  if (owned_objects_ >= options_.max_owned_objects_) {
    throw ObjectOwnershipQuotaBusy("Raft object ownership budget occupied; maintenance or retention must make progress");
  }
  const auto id = next_object_;
  ObjectTransaction transaction{{{ObjectOperation::Create, Key(id), 0, ObjectSizeMode::Variable, {}}},
                                {Change(0, 0, Words({MAGIC, 1, id + 1, options_.segment_bytes_})), Own(id, kind, 0)}};
  if (!cancel_on_drain) {
    Commit(std::move(transaction));
    ++next_object_;
    ++owned_objects_;
    return id;
  }
  transaction.objects_.front().common_only_ = true;
  auto submitted = storage_->SubmitObjects(transaction);
  while (submitted.admission_ == IOAdmission::Full) {
    candidate_full_retries_.fetch_add(1);
    if (IsDraining()) throw ObjectRetryCancelled();
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    submitted = storage_->SubmitObjects(transaction);
  }
  if (submitted.admission_ != IOAdmission::Accepted) {
    if (IsDraining()) throw ObjectRetryCancelled();
    const auto state = storage_->State();
    if (const auto error = state.error_ ? state.error_ : state.object_error_) std::rethrow_exception(error);
    throw MetadataError(MetadataErrorCode::NotReady, "Raft object submission stopped");
  }
  auto &ticket = *submitted.ticket_;
  InFlightGuard in_flight(in_flight_try_commits_, in_flight_metadata_waits_);
  while (!ticket.WaitFor(std::chrono::milliseconds(1))) {
    in_flight.Observe(ticket.WaitingForMetadataAdmission());
    if (IsDraining()) {
      ticket.Cancel();
      // Wait for the actual result: cancellation may race with Journal admission.
      ticket.Wait();
      break;
    }
  }
  const auto result = ticket.Result();
  switch (ticket.Disposition()) {
    case ObjectTransactionDisposition::Durable:
      ++next_object_;
      ++owned_objects_;
      if (IsDraining()) {
        lock.unlock();
        RetireOrDefer(id, kind);
        throw ObjectRetryCancelled();
      }
      return id;
    case ObjectTransactionDisposition::Yielded:
      if (IsDraining()) throw ObjectRetryCancelled();
      std::rethrow_exception(result.error_ ? result.error_ : std::make_exception_ptr(ObjectRetryCancelled()));
    case ObjectTransactionDisposition::Indeterminate: {
      const auto error = result.error_
                             ? result.error_
                             : std::make_exception_ptr(std::runtime_error("Raft object commit indeterminate"));
      {
        std::lock_guard state_lock(state_->mutex_);
        if (!state_->error_) state_->error_ = error;
      }
      std::rethrow_exception(error);
    }
    case ObjectTransactionDisposition::SpaceUnavailable:
    case ObjectTransactionDisposition::Failed:
      std::rethrow_exception(result.error_ ? result.error_
                                         : std::make_exception_ptr(std::runtime_error("Raft object commit failed")));
  }
  throw std::runtime_error("Raft object commit failed");
}
auto RaftObjectStorage::TryCandidate(uint64_t kind) -> std::optional<uint64_t> {
  std::unique_lock lock(allocation_mutex_, std::try_to_lock);
  if (!lock.owns_lock() || IsDraining() || (kind == 1 && SnapshotQuotaDeferred()) || !HasCandidateBudget())
    return std::nullopt;
  if (next_object_ == UINT64_MAX) throw std::runtime_error("Raft object identities exhausted");
  const auto id = next_object_;
  const auto sub = TryCommitDetailed({{{ObjectOperation::Create, Key(id), 0, ObjectSizeMode::Variable, {}}},
                                      {Change(0, 0, Words({MAGIC, 1, id + 1, options_.segment_bytes_})),
                                       Own(id, kind, 0)}});
  if (sub.result_ == TryCommitResult::NotAdmitted || sub.result_ == TryCommitResult::SpaceUnavailable) {
    return std::nullopt;
  }
  if (sub.result_ != TryCommitResult::Durable) std::rethrow_exception(sub.error_);
  ++next_object_;
  ++owned_objects_;
  return id;
}
auto RaftObjectStorage::Lease(uint64_t object) -> std::shared_ptr<void> {
  std::lock_guard lock(state_->mutex_);
  if (state_->error_) {
    std::rethrow_exception(state_->error_);
  }
  const auto owner = Control(OWNERS, object);
  if (!owner) {
    throw std::runtime_error("Raft body has been deleted");
  }
  ByteReader in(*owner);
  in.ReadU64();
  if (in.ReadU64() == 2) {
    throw std::runtime_error("Raft body is retired");
  }
  struct Use {
    std::shared_ptr<State> state_;
    uint64_t object_;
    bool registered_{false};
    ~Use() {
      if (!registered_) {
        return;
      }
      std::lock_guard guard(state_->mutex_);
      if (--state_->users_.at(object_) == 0) {
        state_->users_.erase(object_);
      }
    }
  };
  auto use = std::make_shared<Use>();
  use->state_ = state_;
  use->object_ = object;
  ++state_->users_[object];
  use->registered_ = true;
  return use;
}
void RaftObjectStorage::Append(uint64_t object, const std::vector<std::byte> &bytes) {
  size_t offset = 0;
  while (offset < bytes.size()) {
    const auto size = std::min<uint64_t>(options_.io_chunk_bytes_, bytes.size() - offset);
    std::vector<std::byte> part(bytes.begin() + static_cast<ptrdiff_t>(offset),
                                bytes.begin() + static_cast<ptrdiff_t>(offset + size));
    Commit({{{ObjectOperation::Append, Key(object), 0, ObjectSizeMode::Variable, std::move(part)}}, {}});
    offset += size;
  }
}
// Receive-only path. TryCommitDetailed waits for the real terminal disposition,
// including when cancellation races with Journal admission.
void RaftObjectStorage::CommitCancelOnDrain(ObjectTransaction transaction) {
  for (;;) {
    const auto result = TryCommitDetailed(transaction);
    if (result.result_ == TryCommitResult::Durable) return;
    if (result.result_ != TryCommitResult::NotAdmitted) {
      if (result.error_) std::rethrow_exception(result.error_);
      throw std::runtime_error("snapshot receive commit failed");
    }
    // A concurrent node-storage fault takes precedence over normal shutdown.
    const auto state = storage_->State();
    if (const auto error = state.error_ ? state.error_ : state.object_error_) std::rethrow_exception(error);
    if (IsDraining()) throw ObjectRetryCancelled();
    if (state.phase_ != NodeStoragePhase::Serving) {
      if (result.error_) std::rethrow_exception(result.error_);
      throw MetadataError(MetadataErrorCode::NotReady, "Raft object submission stopped");
    }
    if (result.error_) {
      try {
        std::rethrow_exception(result.error_);
      } catch (const MetadataCommitBusy &) {
      } catch (const ObjectIOBusy &) {
      } catch (const AllocationError &e) {
        if (e.Code() != AllocationErrorCode::Busy) throw;
      } catch (const ObjectReferenceError &e) {
        if (e.Code() != ObjectReferenceErrorCode::Busy) throw;
      }
    }
    storage_->WaitForRetry(DrainingFlag());
  }
}
void RaftObjectStorage::AppendCancelOnDrain(uint64_t object, const std::vector<std::byte> &bytes) {
  for (size_t offset = 0; offset < bytes.size();) {
    const auto size = std::min<uint64_t>(options_.io_chunk_bytes_, bytes.size() - offset);
    std::vector<std::byte> part(bytes.begin() + static_cast<ptrdiff_t>(offset),
                                bytes.begin() + static_cast<ptrdiff_t>(offset + size));
    CommitCancelOnDrain({{{ObjectOperation::Append, Key(object), 0, ObjectSizeMode::Variable, std::move(part)}}, {}});
    offset += size;
  }
}
void RaftObjectStorage::ResizeCancelOnDrain(uint64_t object, uint64_t size) {
  CommitCancelOnDrain({{{ObjectOperation::Resize, Key(object), size, ObjectSizeMode::Variable, {}}}, {}});
}
auto RaftObjectStorage::TryAppend(uint64_t object, const std::vector<std::byte> &bytes, size_t &offset)
    -> TryCommitResult {
  while (offset < bytes.size()) {
    const auto size = std::min<uint64_t>(options_.io_chunk_bytes_, bytes.size() - offset);
    std::vector<std::byte> part(bytes.begin() + static_cast<ptrdiff_t>(offset),
                                bytes.begin() + static_cast<ptrdiff_t>(offset + size));
    const auto sub = TryCommitDetailed(
        {{{ObjectOperation::Append, Key(object), 0, ObjectSizeMode::Variable, std::move(part)}}, {}});
    if (sub.result_ == TryCommitResult::NotAdmitted) return TryCommitResult::NotAdmitted;
    if (sub.result_ != TryCommitResult::Durable) std::rethrow_exception(sub.error_);
    offset += size;
  }
  return TryCommitResult::Durable;
}
auto RaftObjectStorage::Read(uint64_t object, uint64_t offset, size_t size) -> std::vector<std::byte> {
  std::vector<std::byte> out(size);
  size_t done = 0;
  while (done < size) {
    const auto amount = std::min<uint64_t>(options_.io_chunk_bytes_, size - done);
    // Published byte ranges are immutable. A fresh mapping permits tail COW
    // without keeping obsolete physical mappings pinned between requests.
    auto read = storage_->ReadObject(storage_->Objects(), Key(object), offset + done, amount);
    read.Wait();
    if (read.Size() != amount) {
      throw std::runtime_error("Raft object body truncated");
    }
    read.CopyTo(out.data() + done, amount);
    done += amount;
  }
  return out;
}
void RaftObjectStorage::AttachLog(const std::shared_ptr<ObjectLogStore> &log) {
  std::lock_guard lock(state_->mutex_);
  log_ = log;
}
auto RaftObjectStorage::DeferredCount() const -> size_t {
  std::lock_guard lock(state_->mutex_);
  return state_->deferred_retire_.size();
}
auto RaftObjectStorage::RecordedError() const -> std::exception_ptr {
  std::lock_guard lock(state_->mutex_);
  return state_->error_;
}
auto RaftObjectStorage::Collect(size_t limit) -> size_t {
  size_t count = 0;
  // One serialized maintenance caller. State locks protect only in-memory
  // ownership; no metadata lookup, planning, or submission runs under them.
  for (size_t examined = 0; examined < limit; ++examined) {
    if (IsDraining()) break;
    std::optional<std::pair<uint64_t, uint64_t>> deferred;
    {
      std::lock_guard lock(state_->mutex_);
      if (!state_->deferred_retire_.empty()) deferred = *state_->deferred_retire_.begin();
    }
    try {
      bool deferred_space_pressure = false;
      if (deferred) {
        const auto [object, kind] = *deferred;
        const auto owner = Control(OWNERS, object);
        uint64_t status = 2;
        if (owner) {
          ByteReader in(*owner);
          in.ReadU64();
          status = in.ReadU64();
        }
        if (!owner || status != 0) {
          std::lock_guard lock(state_->mutex_);
          state_->deferred_retire_.erase(object);
          if (owner && status == 2) gc_cursor_ = object;
        } else {
          const auto sub = TryCommitDetailed({{}, {Own(object, kind, 2)}});
          if (sub.result_ == TryCommitResult::NotAdmitted) break;
          if (sub.result_ == TryCommitResult::SpaceUnavailable) {
            // Keep deferred_retire_ intact, but fall through to reclamation /
            // Unmap paths so space pressure does not head-of-line block GC.
            deferred_space_pressure = true;
          } else {
            {
              std::lock_guard lock(state_->mutex_);
              state_->deferred_retire_.erase(object);
            }
            if (sub.result_ != TryCommitResult::Durable) std::rethrow_exception(sub.error_);
            gc_cursor_ = object;
            // Fall through: even Collect(1) can retire AND remove this body.
          }
        }
      }
      if (!deferred || deferred_space_pressure) {
        const bool log_turn = log_turn_;
        log_turn_ = !log_turn_;
        if (log_turn) {
          std::shared_ptr<ObjectLogStore> log;
          {
            std::lock_guard lock(state_->mutex_);
            log = log_.lock();
          }
          if (log && log->Maintain()) continue;
        }
      }
      ProgressWork progress(true);
      auto page = storage_->Objects().Controls(Key(OWNERS), gc_cursor_, 1);
      if (page.empty()) {
        gc_cursor_ = 0;
        break;
      }
      const auto &e = page.front();
      gc_cursor_ = e.item_ + 1;
      ByteReader in(e.value_);
      in.ReadU64();
      if (in.ReadU64() != 2) continue;
      {
        std::lock_guard lock(state_->mutex_);
        if (state_->users_.count(e.item_) != 0) continue;
        // Retired state prevents acquiring a new lease after this short lock.
      }
      uint64_t remaining = 0;
      try {
        remaining = storage_->Objects().PlanTailTrim(Key(e.item_), options_.io_chunk_bytes_);
      } catch (const MetadataCommitBusy &) {
        gc_cursor_ = e.item_;
        break;
      } catch (const ObjectIOBusy &) {
        gc_cursor_ = e.item_;
        break;
      }
      const auto sub = remaining != 0
                           ? TryCommitDetailed(
                                 {{{ObjectOperation::Resize, Key(e.item_), remaining, ObjectSizeMode::Variable, {}}},
                                  {}})
                           : TryCommitDetailed(
                                 {{{ObjectOperation::Remove, Key(e.item_), 0, ObjectSizeMode::Variable, {}}},
                                  {Change(OWNERS, e.item_, std::nullopt)}});
      if (sub.result_ == TryCommitResult::NotAdmitted || sub.result_ == TryCommitResult::SpaceUnavailable) {
        gc_cursor_ = e.item_;
        break;
      }
      if (sub.result_ != TryCommitResult::Durable) std::rethrow_exception(sub.error_);
      if (remaining != 0) {
        gc_cursor_ = e.item_;
        continue;
      }
      // A retirement record alone does not release the ownership budget.
      --owned_objects_;
      ++count;
    } catch (const MetadataCommitBusy &) {
      break;
    } catch (const ObjectIOBusy &) {
      break;
    }
  }
  return count;
}
}  // namespace bustub
