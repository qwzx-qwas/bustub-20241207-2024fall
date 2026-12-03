//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// persistent_state.cpp
//
//===----------------------------------------------------------------------===//

#include "raft/persistent_state.h"
#include "raft/object_storage.h"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <utility>

namespace bustub {

namespace {
auto Recover(const std::filesystem::path &raft_directory, const std::shared_ptr<DurableStorage> &storage,
             const std::shared_ptr<RaftStateMachine> &state_machine, const std::shared_ptr<RaftObjectStorage> &objects,
             PreparedRaftStores *prepared = nullptr)
    -> RecoveredRaftPersistentState {
  if ((!objects && (raft_directory.empty() || storage == nullptr)) || state_machine == nullptr ||
      (state_machine->LastApplied() != 0 && !state_machine->LocalRecoveryPoint())) {
    throw std::runtime_error("invalid Raft persistent-state recovery configuration");
  }

  auto stable_store = prepared ? std::move(prepared->stable_) :
      (objects ? StableStore::OpenObjects(objects) : StableStore::Open(raft_directory, storage));
  auto snapshot_store =
      prepared ? std::move(prepared->snapshots_) :
      (objects ? SnapshotStore::OpenObjects(objects) : SnapshotStore::Open(raft_directory / "snapshots", storage));
  const auto latest_snapshot = snapshot_store->Latest();
  const auto latest_index = latest_snapshot.has_value() ? latest_snapshot->last_included_index_ : 0;
  const auto recovery_snapshot = snapshot_store->OldestRetained();
  const auto recovery_index = recovery_snapshot.has_value() ? recovery_snapshot->last_included_index_ : 0;
  const auto recovery_term = recovery_snapshot.has_value() ? recovery_snapshot->last_included_term_ : 0;
  const auto effective_commit = std::max(stable_store->State().commit_index_, latest_index);
  const auto local = state_machine->LocalRecoveryPoint();
  const bool use_local = local && local->index_ >= latest_index;
  if (use_local && (local->index_ != state_machine->LastApplied() || local->index_ > effective_commit)) {
    throw std::runtime_error("local checkpoint does not match committed Raft history");
  }
  auto validate_local = [&](std::optional<uint64_t> term) {
    if (use_local && term != std::optional<uint64_t>{local->term_}) {
      throw std::runtime_error("local checkpoint does not match committed Raft history");
    }
  };

  std::optional<LogStoreRecoveryProbe> probe;
  std::unique_ptr<LogStore> object_candidate;
  try {
    const auto boundary = use_local && !latest_snapshot ? local->index_ : latest_index;
    if (objects) {
      if (prepared && prepared->log_error_) std::rethrow_exception(prepared->log_error_);
      object_candidate = prepared ? std::move(prepared->log_) : LogStore::ProbeObjects(objects, effective_commit);
      probe = object_candidate->RecoveryProbe(recovery_index, boundary);
    } else {
      probe = LogStore::ProbeRecovery(raft_directory / "log", storage, effective_commit, recovery_index, boundary);
    }
  } catch (const std::system_error &error) {
    if (IsUnreadableStorageError(error) || !latest_snapshot.has_value() || effective_commit != latest_index) {
      throw;
    }
  } catch (...) {
    if (!latest_snapshot.has_value() || effective_commit != latest_index) {
      throw;
    }
  }

  const bool latest_boundary_matches =
      latest_snapshot.has_value() && probe.has_value() &&
      probe->latest_boundary_term_ == std::optional<uint64_t>{latest_snapshot->last_included_term_};
  bool recovery_boundary_matches = false;
  bool log_already_uses_latest = false;
  if (probe.has_value()) {
    if (!recovery_snapshot.has_value()) {
      recovery_boundary_matches = probe->snapshot_base_index_ == 0 && probe->snapshot_base_term_ == 0;
    } else if (probe->snapshot_base_index_ < recovery_index) {
      recovery_boundary_matches = probe->recovery_boundary_term_ == std::optional<uint64_t>{recovery_term};
    } else if (probe->snapshot_base_index_ == recovery_index) {
      recovery_boundary_matches = probe->snapshot_base_term_ == recovery_term;
    }
    log_already_uses_latest = latest_snapshot.has_value() && probe->snapshot_base_index_ == latest_index &&
                              probe->snapshot_base_term_ == latest_snapshot->last_included_term_;
    recovery_boundary_matches = recovery_boundary_matches || log_already_uses_latest;
  }

  if (!latest_snapshot.has_value()) {
    if (!probe.has_value() || !recovery_boundary_matches) {
      throw std::runtime_error("Raft log has no matching state-machine recovery base");
    }
    validate_local(probe->latest_boundary_term_);
    auto log = objects ? LogStore::OpenObjects(std::move(object_candidate), 0, 0)
                       : LogStore::Open(raft_directory / "log", storage, effective_commit);
    return {std::move(stable_store), std::move(log), std::move(snapshot_store)};
  }

  const bool latest_covers_commit = effective_commit == latest_index;
  if (!latest_covers_commit) {
    // H > S can only be reconstructed by replaying every committed entry in
    // (S, H]. A term mismatch at S means this suffix belongs to another log;
    // neither the snapshot nor a lower commit index may be substituted.
    if (!latest_boundary_matches) {
      throw std::runtime_error("Raft committed suffix does not match the latest snapshot boundary");
    }
  }

  const bool rebuild_from_latest = latest_covers_commit && !latest_boundary_matches;
  const bool promote_latest_recovery = latest_boundary_matches && !recovery_boundary_matches;
  // Validate the complete FSM image before advancing H, cleaning the journal,
  // or pruning a recovery generation. This also keeps RaftNode construction
  // free of durable side effects before snapshot decoding can fail.
  if (use_local) {
    if (local->index_ == latest_index) {
      // Also covers rebuilding a damaged log wholly covered by this snapshot.
      validate_local(latest_snapshot->last_included_term_);
    } else {
      // The existing probe has two boundary slots, already used by the retained
      // portable snapshots. Read the third boundary before Open can rewrite the
      // log base, HardState can advance, or an old snapshot can be retired.
      const auto local_probe =
          objects ? object_candidate->RecoveryProbe(recovery_index, local->index_)
                  : LogStore::ProbeRecovery(raft_directory / "log", storage, effective_commit, recovery_index,
                                            local->index_);
      validate_local(local_probe.latest_boundary_term_);
    }
  } else {
    state_machine->LoadSnapshot(snapshot_store->Input(*latest_snapshot), latest_index);
  }
  const auto hard_state = stable_store->State();
  if (hard_state.commit_index_ < latest_index) {
    stable_store->Update(hard_state.current_term_, hard_state.voted_for_, latest_index);
  }

  std::unique_ptr<LogStore> log_store;
  if (rebuild_from_latest) {
    // This is the sole destructive escape hatch. Validate the complete FSM
    // image before advancing H or replacing any pre-install log material.
    log_store =
        objects ? LogStore::RebuildObjects(objects, latest_index, latest_index, latest_snapshot->last_included_term_)
                : LogStore::RebuildFromVerifiedSnapshot(raft_directory / "log", storage, latest_index, latest_index,
                                                        latest_snapshot->last_included_term_);
    snapshot_store->RetainOnlyLatest();
  } else {
    auto selected_recovery_index = recovery_index;
    auto selected_recovery_term = recovery_term;
    const bool retire_previous = (promote_latest_recovery || log_already_uses_latest) && recovery_index != latest_index;
    if (retire_previous) {
      selected_recovery_index = latest_index;
      selected_recovery_term = latest_snapshot->last_included_term_;
    }
    log_store = objects
                    ? LogStore::OpenObjects(std::move(object_candidate), selected_recovery_index, selected_recovery_term)
                    : LogStore::Open(raft_directory / "log", storage, effective_commit, selected_recovery_index,
                                     selected_recovery_term);
    if (retire_previous) {
      snapshot_store->RetainOnlyLatest();
    }
  }
  return {std::move(stable_store), std::move(log_store), std::move(snapshot_store)};
}

}  // namespace

auto PrepareRaftStores(const std::shared_ptr<RaftObjectStorage> &objects) -> PreparedRaftStores {
  PreparedRaftStores result;
  result.stable_ = StableStore::OpenObjects(objects);
  result.snapshots_ = SnapshotStore::OpenObjects(objects);
  const auto latest = result.snapshots_->Latest();
  const auto commit = std::max(result.stable_->State().commit_index_, latest ? latest->last_included_index_ : 0);
  try { result.log_ = LogStore::ProbeObjects(objects, commit); }
  catch (...) { result.log_error_ = std::current_exception(); }
  return result;
}
auto RecoverRaftPersistentState(std::shared_ptr<RaftObjectStorage> objects,
                                const std::shared_ptr<RaftStateMachine> &machine, PreparedRaftStores prepared)
    -> RecoveredRaftPersistentState {
  if (!objects || !prepared.stable_ || !prepared.snapshots_) throw std::invalid_argument("missing prepared stores");
  return Recover({}, nullptr, machine, objects, &prepared);
}

auto RecoverRaftPersistentState(const std::filesystem::path &directory, const std::shared_ptr<DurableStorage> &storage,
                                const std::shared_ptr<RaftStateMachine> &machine) -> RecoveredRaftPersistentState {
  return Recover(directory, storage, machine, nullptr);
}
auto RecoverRaftPersistentState(std::shared_ptr<RaftObjectStorage> objects,
                                const std::shared_ptr<RaftStateMachine> &machine) -> RecoveredRaftPersistentState {
  if (!objects) {
    throw std::invalid_argument("missing object storage");
  }
  return Recover({}, nullptr, machine, objects);
}
}  // namespace bustub
