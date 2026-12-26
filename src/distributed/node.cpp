//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// node.cpp
//
//===----------------------------------------------------------------------===//

#include "distributed/node.h"
#include "storage/disk/storage_error_policy.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <fcntl.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>  // NOLINT(build/c++11)
#include <cstring>
#include <cstdlib>
#include <iostream>
#include <list>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

#include "common/framed_socket.h"
#include "distributed/request_fingerprint.h"
#include "raft/persistent_state.h"
#include "recovery/log_codec.h"

namespace bustub {
namespace {

static_assert(CommandBatchCodec::MAX_ENCODED_BATCH_BYTES == LogCodec::MAX_PAYLOAD_BYTES,
              "an encoded CommandBatch must fit one LogCodec payload");

class SocketGuard {
 public:
  explicit SocketGuard(int socket_fd) : socket_fd_(socket_fd) {}
  ~SocketGuard() {
    if (socket_fd_ >= 0) {
      close(socket_fd_);
    }
  }
  SocketGuard(const SocketGuard &) = delete;
  auto operator=(const SocketGuard &) -> SocketGuard & = delete;
  auto Release() -> int {
    const auto result = socket_fd_;
    socket_fd_ = -1;
    return result;
  }

 private:
  int socket_fd_;
};

auto OpenListener(TcpEndpoint *endpoint) -> int {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_protocol = IPPROTO_TCP;
  hints.ai_flags = AI_PASSIVE;
  addrinfo *addresses = nullptr;
  const auto port = std::to_string(endpoint->port_);
  const auto status = getaddrinfo(endpoint->host_.c_str(), port.c_str(), &hints, &addresses);
  if (status != 0) {
    throw std::runtime_error("cannot resolve client listen endpoint " + endpoint->ToString() + ": " +
                             gai_strerror(status));
  }
  int listener = -1;
  for (auto *address = addresses; address != nullptr; address = address->ai_next) {
    const auto candidate = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (candidate < 0) {
      continue;
    }
    SocketGuard guard(candidate);
    int reuse = 1;
    setsockopt(candidate, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    if (bind(candidate, address->ai_addr, address->ai_addrlen) == 0 && listen(candidate, 128) == 0) {
      listener = guard.Release();
      break;
    }
  }
  freeaddrinfo(addresses);
  if (listener < 0) {
    throw std::runtime_error("cannot bind client endpoint " + endpoint->ToString() + ": " + std::strerror(errno));
  }
  if (endpoint->port_ == 0) {
    sockaddr_storage address{};
    socklen_t size = sizeof(address);
    if (getsockname(listener, reinterpret_cast<sockaddr *>(&address), &size) != 0) {
      close(listener);
      throw std::runtime_error("cannot inspect dynamic client listen endpoint");
    }
    endpoint->port_ = address.ss_family == AF_INET ? ntohs(reinterpret_cast<sockaddr_in *>(&address)->sin_port)
                                                   : ntohs(reinterpret_cast<sockaddr_in6 *>(&address)->sin6_port);
  }
  return listener;
}

auto ErrorPayload(const std::string &message) -> std::vector<std::byte> {
  const auto *begin = reinterpret_cast<const std::byte *>(message.data());
  return {begin, begin + message.size()};
}

}  // namespace

void DistributedNodeConfig::Validate() const {
  if (object_storage_ && (!object_storage_->storage_.objects_ || !object_storage_->storage_.transactions_ ||
                          !object_storage_->pages_ || object_storage_->pages_->pages_per_object_ == 0)) {
    throw std::runtime_error("Raft object deployment requires object IO, transactions and explicit page configuration");
  }
  if (node_id_ == 0 || group_id_.empty() || group_id_.size() > 128 || data_directory_.empty() ||
      raft_listen_.host_.empty() || client_listen_.host_.empty() || peers_.size() != 2 ||
      election_timeout_min_ms_ == 0 || election_timeout_min_ms_ >= election_timeout_max_ms_ ||
      heartbeat_interval_ms_ == 0 || heartbeat_interval_ms_ > (election_timeout_min_ms_ - 1) / 2 ||
      tick_interval_ms_ == 0 || tick_interval_ms_ > heartbeat_interval_ms_ || client_timeout_ms_ == 0 ||
      client_idle_timeout_ms_ == 0 || buffer_pool_size_ == 0 || snapshot_threshold_entries_ == 0 || max_write_requests_ == 0 ||
      max_write_command_bytes_ == 0 || max_write_command_bytes_ > CommandBatchCodec::MAX_ENCODED_BATCH_BYTES ||
      max_write_bytes_ < 4 * max_write_command_bytes_) {
    throw std::runtime_error("invalid distributed node configuration");
  }
  std::set<std::string> raft_addresses{raft_listen_.ToString()};
  std::set<std::string> client_addresses{client_listen_.ToString()};
  for (const auto &[peer_id, peer] : peers_) {
    if (peer_id == 0 || peer_id == node_id_ || peer.raft_endpoint_.host_.empty() || peer.raft_endpoint_.port_ == 0 ||
        peer.client_endpoint_.host_.empty() || peer.client_endpoint_.port_ == 0 ||
        !raft_addresses.insert(peer.raft_endpoint_.ToString()).second ||
        !client_addresses.insert(peer.client_endpoint_.ToString()).second) {
      throw std::runtime_error("invalid or duplicate distributed peer configuration");
    }
  }
}

auto DistributedNode::Open(DistributedNodeConfig config, std::shared_ptr<DurableStorage> storage)
    -> std::unique_ptr<DistributedNode> {
  config.Validate();
  if (storage == nullptr) {
    storage = std::make_shared<PosixDurableStorage>();
  }
  auto result = std::unique_ptr<DistributedNode>(new DistributedNode(std::move(config), std::move(storage)));
  result->Initialize();
  return result;
}

DistributedNode::DistributedNode(DistributedNodeConfig config, std::shared_ptr<DurableStorage> storage)
    : config_(std::move(config)), storage_(std::move(storage)), bound_client_endpoint_(config_.client_listen_) {}

void DistributedNode::Initialize() {
  client_wake_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (client_wake_fd_ < 0) throw std::runtime_error("cannot open client completion notification");
  directory_ = NodeDirectory::Open(config_.data_directory_, storage_);
  std::vector<NodeId> voters{config_.node_id_};
  for (const auto &[peer_id, peer] : config_.peers_) {
    static_cast<void>(peer);
    voters.push_back(peer_id);
  }
  std::sort(voters.begin(), voters.end());
  directory_->EnsureIdentity(config_.node_id_, config_.group_id_, voters);
  const char *diagnostics = std::getenv("BUSTUB_FATAL_DIAGNOSTICS");
  if (diagnostics && std::strcmp(diagnostics, "1") == 0) {
    fatal_diagnostic_fd_ = open((config_.data_directory_ / "first_fatal.json").c_str(),
                                O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fatal_diagnostic_fd_ < 0) throw std::runtime_error("cannot preopen first fatal diagnostic");
  }
  if (const char *client = std::getenv("BUSTUB_P3_PERFORMANCE_CLIENT")) {
    char *end = nullptr;
    errno = 0;
    performance_diagnostic_client_ = std::strtoull(client, &end, 10);
    if (errno || *end || performance_diagnostic_client_ == 0)
      throw std::runtime_error("invalid P3 diagnostic client identity");
    const char *selector = std::getenv("BUSTUB_P3_DIAGNOSTIC_SELECTION");
    if (!selector) throw std::runtime_error("missing P3 diagnostic selection");
    const auto selector_fd = open(selector, O_RDONLY | O_CLOEXEC);
    const SocketGuard selector_guard(selector_fd);
    struct stat selector_stat {};
    if (selector_fd < 0 || fstat(selector_fd, &selector_stat) != 0 ||
        selector_stat.st_size < static_cast<off_t>(sizeof(P3DiagnosticSelection)))
      throw std::runtime_error("invalid P3 diagnostic selection file");
    void *mapping = mmap(nullptr, sizeof(P3DiagnosticSelection), PROT_READ, MAP_SHARED, selector_fd, 0);
    if (mapping == MAP_FAILED) throw std::runtime_error("cannot map P3 diagnostic selection");
    performance_selection_ = static_cast<const P3DiagnosticSelection *>(mapping);
    performance_diagnostic_fd_ = open((config_.data_directory_ / "performance_diagnostic.json").c_str(),
                                     O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (performance_diagnostic_fd_ < 0) throw std::runtime_error("cannot preopen performance diagnostic");
  }
  if (config_.object_storage_) {
    const auto &deployment = *config_.object_storage_;
    local_storage_ = std::make_shared<NodeStorage>(deployment.storage_);
    local_storage_->Open();
    object_storage_ = RaftObjectStorage::Open(local_storage_, deployment.space_, deployment.raft_);
    object_storage_->EnsureIdentity(config_.node_id_, config_.group_id_, voters);
  }
  // Store validation reads are independent of A's private working-space restore.
  // This scoped use of the existing executor drains before any dependent repair.
  std::unique_ptr<TaskExecutor> preparation;
  std::shared_ptr<TaskExecutor::Result<PreparedRaftStores>> stores;
  if (object_storage_) {
    preparation = std::make_unique<TaskExecutor>(1, 1, local_storage_->MemoryBudget(), std::function<void()>{});
    stores = preparation->Submit(4096, true, [objects = object_storage_] { return PrepareRaftStores(objects); });
  }
  if (config_.object_storage_) {
    const auto &deployment = *config_.object_storage_;
    state_machine_ = BusTubRaftStateMachine::OpenObjectPages(
        directory_.get(), storage_, config_.buffer_pool_size_,
        {local_storage_, {deployment.pages_->pages_per_object_, {deployment.space_, 5}}, deployment.pages_->cache_});
  } else {
    state_machine_ = BusTubRaftStateMachine::Open(directory_.get(), storage_, config_.buffer_pool_size_);
  }
  if (preparation) preparation->Drain();
  auto recovered = object_storage_ ? RecoverRaftPersistentState(object_storage_, state_machine_,
                                        stores ? stores->Take() : PrepareRaftStores(object_storage_))
                                   : RecoverRaftPersistentState(directory_->RaftDirectory(), storage_, state_machine_);
  stores.reset();
  preparation.reset();

  std::map<NodeId, TcpEndpoint> raft_peers;
  for (const auto &[peer_id, peer] : config_.peers_) {
    raft_peers.emplace(peer_id, peer.raft_endpoint_);
  }
  transport_ = std::make_shared<TcpRaftTransport>(config_.node_id_, config_.group_id_, config_.raft_listen_,
                                                  std::move(raft_peers), 250, 10000,
                                                  local_storage_ ? local_storage_->MemoryBudget() : nullptr);
  write_memory_ = ResourceAccount::Create(local_storage_ ? local_storage_->MemoryBudget() : nullptr);
  raft_node_ = std::make_unique<RaftNode>(
      RaftNodeConfig{config_.node_id_, std::move(voters), config_.election_timeout_min_ms_,
                     config_.election_timeout_max_ms_, config_.heartbeat_interval_ms_, config_.group_id_,
                     MakeRandomElectionTimeoutSource(), local_storage_ ? local_storage_->MemoryBudget() : nullptr,
                     [this] { Wake(); },
                     config_.object_storage_ ? config_.object_storage_->raft_.max_batch_entries_ : 128,
                     config_.object_storage_ ? config_.object_storage_->raft_.max_batch_bytes_ : 1024U * 1024U},
      transport_, std::move(recovered.stable_store_), std::move(recovered.log_store_), state_machine_,
      std::move(recovered.snapshot_store_));
  if (performance_diagnostic_fd_ >= 0) raft_node_->EnableDiagnosticTimings();
}

DistributedNode::~DistributedNode() {
  FlushFatalDiagnostic();
  Stop();
  raft_node_.reset();
  if (client_wake_fd_ >= 0) close(client_wake_fd_);
  if (fatal_diagnostic_fd_ >= 0) close(fatal_diagnostic_fd_);
  if (performance_diagnostic_fd_ >= 0) close(performance_diagnostic_fd_);
  if (performance_selection_) munmap(const_cast<P3DiagnosticSelection *>(performance_selection_),
                                     sizeof(P3DiagnosticSelection));
}

void DistributedNode::RecordFatal(const char *boundary, const std::exception *error) noexcept {
  const auto snap = state_machine_->RaftSnapshotProgress();
  const auto ckpt = state_machine_->CheckpointProgress();
  first_fatal_.Record(fatal_diagnostic_fd_, config_.node_id_, raft_node_->CurrentTerm(), raft_node_->CommitIndex(),
                      raft_node_->LastApplied(), raft_node_->PublishedAppliedIndex(), boundary, error,
                      std::strcmp(boundary, "client_poll") == 0 ? "client_poll" : "unknown",
                      SnapshotPhaseName(snap.phase_), snap.index_, SnapshotPhaseName(ckpt.phase_), ckpt.index_);
}

void DistributedNode::FlushFatalDiagnostic() noexcept {
  if (first_fatal_.Flush(fatal_diagnostic_fd_) != 0) {
    constexpr char failed[] = "FIRST_FATAL_DIAGNOSTIC_EXPORT_FAILED\n";
    static_cast<void>(write(STDERR_FILENO, failed, sizeof(failed) - 1));
  }
}

void DistributedNode::NotifyClients() {
  const uint64_t one = 1;
  static_cast<void>(write(client_wake_fd_, &one, sizeof(one)));
}

void DistributedNode::Wake() {
  work_ready_.store(true);
  state_changed_.notify_all();
  NotifyClients();
}

void DistributedNode::Start() {
  std::unique_lock lock(mutex_);
  if (running_) {
    throw std::runtime_error("distributed node is already running");
  }
  bound_client_endpoint_ = config_.client_listen_;
  client_listen_fd_ = OpenListener(&bound_client_endpoint_);
  try {
    transport_->Start([this](const RaftEnvelope &envelope) {
      // Start may roll back transport threads before the node mutex is released.
      if (!running_) return;
      std::lock_guard node_lock(mutex_);
      if (!running_ || fatal_error_ != nullptr) {
        return;
      }
      try {
        raft_node_->Receive(envelope.from_, envelope.message_);
        ReconcileActiveWrite();
        CompleteReadRounds();
      } catch (const std::exception &error) {
        fatal_error_ = std::current_exception();
        RecordFatal("raft_receive_or_reconcile", &error);
      } catch (...) {
        fatal_error_ = std::current_exception();
        RecordFatal("raft_receive_or_reconcile", nullptr);
      }
      state_changed_.notify_all();
      NotifyClients();
    });
    raft_node_->ClearSnapshotQuotaDeferred();
    snapshot_draining_ = false;
    read_fault_slot_->stopping_.store(false, std::memory_order_release);
    stopping_.store(false, std::memory_order_release);
    running_ = true;
    tick_thread_ = std::thread([this] { TickLoop(); });
    client_thread_ = std::thread([this] { ClientLoop(); });
    if (storage_draining_) {
      object_storage_->LeaveDraining();
      storage_draining_ = false;
    }
    if (object_storage_) {
      std::weak_ptr<RaftObjectStorage> owner = object_storage_;
      auto retirer = state_machine_->RetiredWorkspaces();
      if (retirer) retirer->SetCancelled(false);
      local_storage_->SetStoreMaintenance([owner, retirer] {
        if (retirer) retirer->Collect(1, retirer->Cancellation());
        if (auto store = owner.lock()) store->Collect(1);
      });
    }
  } catch (...) {
    const auto error = std::current_exception();
    const bool started = running_;
    lock.unlock();
    if (started) {
      Stop();
    } else {
      transport_->Stop();
      close(client_listen_fd_);
      client_listen_fd_ = -1;
    }
    std::rethrow_exception(error);
  }
}

void DistributedNode::Stop() {
  read_fault_slot_->stopping_.store(true, std::memory_order_release);
  stopping_.store(true, std::memory_order_release);
  if (!running_.exchange(false)) {
    return;
  }
  Wake();
  if (client_listen_fd_ >= 0) {
    shutdown(client_listen_fd_, SHUT_RDWR);
  }
  if (tick_thread_.joinable()) {
    tick_thread_.join();
  }
  if (client_thread_.joinable()) {
    client_thread_.join();
  }
  transport_->Stop();
  {
    std::lock_guard lock(mutex_);
    // External result owners must release executor permits before protocol drain.
    for (auto &[id, active] : writes_) active->work_.reset();
    writes_.clear();
    clients_.clear();
    control_work_.reset();
    analysis_work_.reset();
    table_writes_.clear();
    catalog_writes_.clear();
    write_bytes_ = 0;
    read_rounds_.clear();
    open_read_round_.reset();
  }
  if (client_listen_fd_ >= 0) {
    close(client_listen_fd_);
    client_listen_fd_ = -1;
  }
  // Client/result owners are gone before any protocol drain. Keep this outer
  // storage drain active until Start; RaftNode::Drain adds only a nested owner.
  if (object_storage_ && !storage_draining_) {
    object_storage_->EnterDraining();
    storage_draining_ = true;
  }
  if (auto retirer = state_machine_->RetiredWorkspaces()) retirer->SetCancelled(true);
  struct SnapshotDrainingGuard {
    BusTubRaftStateMachine &machine_;
    explicit SnapshotDrainingGuard(BusTubRaftStateMachine &machine) : machine_(machine) {
      machine_.SetSnapshotDraining(true);
    }
    ~SnapshotDrainingGuard() { machine_.SetSnapshotDraining(false); }
  } snapshot_draining(*state_machine_);
  auto record_stop_error = [&](const char *boundary, const std::exception_ptr &error) {
    if (!error || IsExpectedShutdownError(error, stopping_.load(std::memory_order_acquire))) {
      return;
    }
    std::lock_guard lock(mutex_);
    if (!fatal_error_) {
      fatal_error_ = error;
      try {
        std::rethrow_exception(error);
      } catch (const std::exception &e) {
        RecordFatal(boundary, &e);
      } catch (...) {
        RecordFatal(boundary, nullptr);
      }
    }
  };
  // Each sub-drain runs independently so one failure cannot skip later cleanup.
  // Stop Store callbacks first: their accepted pre-Journal work now cancels,
  // and no new cleanup IO is admitted. GarbageLoop's metadata writeback stays
  // active to finish admitted foreground work. Then drain Raft, then local B.
  if (local_storage_) {
    try {
      local_storage_->SetStoreMaintenance({});
    } catch (...) {
      record_stop_error("stop_store_maintenance", std::current_exception());
    }
  }
  try {
    raft_node_->Drain();
  } catch (...) {
    record_stop_error("stop_raft_drain", std::current_exception());
  }
  try {
    state_machine_->DrainCheckpoint();
  } catch (...) {
    record_stop_error("stop_checkpoint_drain", std::current_exception());
  }
}

auto DistributedNode::HasFatalError() const -> bool {
  std::lock_guard lock(mutex_);
  return fatal_error_ != nullptr;
}

void DistributedNode::TickLoop() {
  auto last_tick = std::chrono::steady_clock::now();
  while (running_) {
    std::unique_lock lock(mutex_);
    state_changed_.wait_for(lock, std::chrono::milliseconds(config_.tick_interval_ms_),
                            [&] { return !running_ || work_ready_.exchange(false); });
    if (!running_) break;
    if (fatal_error_ == nullptr) {
      const char *boundary = "storage_background_error_observation";
      try {
        // Keep Raft's logical clock monotonic across Stop()/Start() on the same
        // production assembly. Wall-clock epochs restart; this counter does not.
        const auto now = std::chrono::steady_clock::now();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_tick).count();
        logical_now_ms_ += elapsed;
        last_tick += std::chrono::milliseconds(elapsed);
        if (local_storage_) {
          const auto state = local_storage_->State();
          if (state.error_) std::rethrow_exception(state.error_);
          if (state.object_error_) std::rethrow_exception(state.object_error_);
        }
        if (object_storage_) {
          if (const auto err = object_storage_->RecordedError()) std::rethrow_exception(err);
        }
        if (auto retirer = state_machine_->RetiredWorkspaces()) {
          if (const auto err = retirer->Error()) std::rethrow_exception(err);
        }
        {
          std::lock_guard fault_lock(read_fault_slot_->mutex_);
          if (read_fault_slot_->error_) std::rethrow_exception(read_fault_slot_->error_);
        }
        if (transport_) {
          if (const auto err = transport_->Error()) std::rethrow_exception(err);
        }
        boundary = "raft_tick_coroutine_observation";
        raft_node_->Tick(logical_now_ms_);
        boundary = "write_reconcile_observation";
        ReconcileActiveWrite();
        boundary = "read_round_completion";
        CompleteReadRounds();
        boundary = "read_round_start";
        StartReadRound();
        boundary = "snapshot_or_checkpoint_observation";
        MaybeCreateSnapshot();
      } catch (const std::exception &error) {
        fatal_error_ = std::current_exception();
        RecordFatal(boundary, &error);
      } catch (...) {
        fatal_error_ = std::current_exception();
        RecordFatal(boundary, nullptr);
      }
    }
    state_changed_.notify_all();
    NotifyClients();
  }
}

auto DistributedNode::AcquireWrite(const std::shared_ptr<ActiveWrite> &active) -> bool {
  if (active->claimed_) return true;
  if (active->blocker_ != 0) return false;
  const auto id = active->sequence_;
  const auto &plan = *active->plan_;
  uint64_t blocker = 0;
  if (!catalog_writes_.empty() && *catalog_writes_.begin() < id) blocker = *catalog_writes_.begin();
  if (plan.scope_ == SqlWritePlan::Scope::CATALOG) {
    // Requests waiting for a missing session predecessor have no business scope yet.
    // Do not let one of them block the very DDL predecessor it needs.
    for (const auto &[sequence, earlier] : writes_) {
      if (sequence >= id) break;
      if (!earlier->control_ && (earlier->plan_ || earlier->proposal_index_ || earlier->prepared_)) {
        blocker = sequence;
        break;
      }
    }
    if (blocker == 0) {
      // Later requests already holding keys must also publish before catalog changes.
      for (const auto &[table, state] : table_writes_)
        if (!state.active_.empty()) {
          blocker = *state.active_.begin();
          break;
        }
    }
  } else {
    auto &table = table_writes_.at(plan.table_);
    if (!table.wide_.empty() && *table.wide_.begin() < id) blocker = *table.wide_.begin();
    if (blocker == 0 && plan.scope_ == SqlWritePlan::Scope::TABLE && !table.active_.empty())
      blocker = *table.active_.begin();
    if (blocker == 0 && table.wide_owner_ != 0) blocker = table.wide_owner_;
    if (blocker == 0)
      for (const auto &key : plan.keys_) {
        auto owner = table.keys_.find(key);
        if (owner != table.keys_.end()) {
          blocker = owner->second;
          break;
        }
      }
    if (blocker == 0) {
      table.active_.insert(id);
      if (plan.scope_ == SqlWritePlan::Scope::TABLE) table.wide_owner_ = id;
      for (const auto &key : plan.keys_) table.keys_.emplace(key, id);
    }
  }
  if (blocker != 0) {
    active->blocker_ = blocker;
    writes_.at(blocker)->waiters_.insert(id);
    return false;
  }
  active->claimed_ = true;
  return true;
}

void DistributedNode::ReleaseWrite(const std::shared_ptr<ActiveWrite> &active) {
  const auto id = active->sequence_;
  if (active->blocker_ != 0) {
    auto blocker = writes_.find(active->blocker_);
    if (blocker != writes_.end()) blocker->second->waiters_.erase(id);
    active->blocker_ = 0;
  }
  if (active->plan_) {
    const auto &plan = *active->plan_;
    if (plan.scope_ == SqlWritePlan::Scope::CATALOG)
      catalog_writes_.erase(id);
    else {
      auto &table = table_writes_.at(plan.table_);
      table.wide_.erase(id);
      if (active->claimed_) {
        table.active_.erase(id);
        if (table.wide_owner_ == id) table.wide_owner_ = 0;
        for (const auto &key : plan.keys_) table.keys_.erase(key);
      }
      if (--table.plans_ == 0) table_writes_.erase(plan.table_);
    }
  }
  active->claimed_ = false;
  active->plan_.reset();
  for (auto waiter : active->waiters_) {
    auto found = writes_.find(waiter);
    if (found != writes_.end()) found->second->blocker_ = 0;
  }
  active->waiters_.clear();
}

auto DistributedNode::DumpPerformanceDiagnostic() -> bool {
  if (performance_diagnostic_fd_ < 0) return true;
  const auto snap = state_machine_->RaftSnapshotProgress();
  const auto ckpt = state_machine_->CheckpointProgress();
  return performance_diagnostic_.Dump(performance_diagnostic_fd_, config_.node_id_, *performance_selection_,
                                      &raft_node_->DiagnosticTimings(), SnapshotPhaseName(snap.phase_), snap.index_,
                                      SnapshotPhaseName(ckpt.phase_), ckpt.index_);
}

void DistributedNode::ObservePerformanceWrite(ActiveWrite &active) {
  // P3 has one closed-loop write per client; attempts of a retried identity are
  // observed on their actual nodes, never joined by positional index.
  auto &sample = active.perf_;
  // Acquire the completed first prepare before reading its earlier start.
  sample.prepare_end_ = active.perf_first_prepare_end_.load(std::memory_order_acquire);
  sample.prepare_start_ = active.perf_first_prepare_start_.load(std::memory_order_relaxed);
  const auto now = NodePerformanceDiagnostic::Now();
  if (active.proposal_index_ != 0) {
    if (sample.index_ == 0) {
      sample.index_ = active.proposal_index_;
      sample.entry_term_ = active.proposal_term_;
      sample.proposed_ = now;
    }
    if (!sample.durable_seen_ && raft_node_->LastLogIndex() >= sample.index_) sample.durable_seen_ = now;
    if (!sample.commit_seen_ && raft_node_->CommitIndex() >= sample.index_) sample.commit_seen_ = now;
    if (!sample.apply_seen_ && raft_node_->LastApplied() >= sample.index_) sample.apply_seen_ = now;
    if (!sample.publish_seen_ && raft_node_->PublishedAppliedIndex() >= sample.index_) sample.publish_seen_ = now;
    sample.stage_ = sample.publish_seen_ ? "published" : sample.apply_seen_ ? "apply_seen" :
                    sample.commit_seen_ ? "commit_seen" : sample.durable_seen_ ? "durable_seen" : "proposal_accepted";
  } else {
    sample.stage_ = active.prepared_ ? "prepared" : active.work_ ? "sql_work_outstanding" : "awaiting_sql_work";
  }
  sample.sampled_ = now;
  performance_diagnostic_.Observe(sample, raft_node_->SnapshotCaptured() ? "captured" :
      raft_node_->SnapshotInProgress() ? "in_progress" : snapshot_draining_ ? "draining" : "none_observed");
}

void DistributedNode::FinishWrite(const std::shared_ptr<ActiveWrite> &active, ClientResponseStatus status,
                                  std::vector<std::byte> bytes) {
  static_cast<void>(raft_node_->TakeProposalResult(active->attempt_id_, active->proposal_offset_));
  ReleaseWrite(active);
  active->response_ = MakeResponse(active->request_id_, status, std::move(bytes));
  if (active->perf_.accepted_) {
    active->perf_.reply_ready_ = NodePerformanceDiagnostic::Now();
    if (status == ClientResponseStatus::COMMITTED && active->perf_.index_ != 0) {
      active->perf_.timings_ = raft_node_->DiagnosticTimings().CopyRecorded(
          active->perf_.index_, active->perf_.entry_term_);
    }
    active->perf_.stage_ = "reply_ready";
    performance_diagnostic_.Complete(active->perf_, status == ClientResponseStatus::COMMITTED);
  }
  if (active->control_) {
    control_work_.reset();
  } else {
    auto &requests = clients_.at(active->client_id_);
    requests.erase(active->request_id_);
    if (requests.empty()) clients_.erase(active->client_id_);
  }
  write_bytes_ -= active->bytes_;
  writes_.erase(active->sequence_);
  // An accepted worker retains active/charge until its actual work ends.
  state_changed_.notify_all();
}

void DistributedNode::ReconcileActiveWrite() {
  // Bounded traversal consumes completion slots, not a pairwise conflict search.
  std::vector<std::shared_ptr<ActiveWrite>> window;
  for (const auto &[id, active] : writes_) window.push_back(active);
  std::vector<std::shared_ptr<ActiveWrite>> ready;
  const size_t maximum_entries = config_.object_storage_ ? config_.object_storage_->raft_.max_batch_entries_ : 128;
  const size_t maximum_bytes =
      config_.object_storage_ ? config_.object_storage_->raft_.max_batch_bytes_ : 1024U * 1024U;
  size_t batch_bytes = 0;
  // Serializing session creation makes the replicated session-count cap exact,
  // including a batch validated before any of its entries has been applied.
  std::shared_ptr<ActiveWrite> opening;
  for (const auto &active : window)
    if (active->window_ && !active->control_ && active->request_id_ == 1) {
      opening = active;
      break;
    }
  for (const auto &active : window) {
    if (!raft_node_->LeaderReady() || raft_node_->CurrentTerm() != active->proposal_term_) {
      FinishWrite(active, ClientResponseStatus::NOT_LEADER);
      continue;
    }
    if (active->perf_.accepted_) ObservePerformanceWrite(*active);
    if (active->control_) {
      if (active->proposal_index_) {
        if (auto result = raft_node_->TakeProposalResult(active->attempt_id_, active->proposal_offset_)) {
          active->attempt_id_ = active->proposal_index_ = 0;
          if (result->status_ == ProposalEntryStatus::Unavailable) {
            FinishWrite(active, ClientResponseStatus::UNAVAILABLE);
          } else if (result->status_ == ProposalEntryStatus::Rejected) {
            try {
              std::rethrow_exception(result->error_);
            } catch (const SqlRequestError &e) {
              FinishWrite(active, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
            }
          }
        } else if (raft_node_->PublishedAppliedIndex() >= active->proposal_index_) {
          FinishWrite(active, ClientResponseStatus::OK);
        }
        continue;
      }
      if (!active->work_ && !active->prepared_) {
        active->work_ = raft_node_->BusinessTasks().Submit(0, false, [state = state_machine_, active] {
          const auto &control = *active->control_;
          auto [needed, observed] =
              state->InspectSessionControl(control.client_id_, control.acknowledged_through_, control.close_);
          if (!needed)
            return WriteWork{WriteWork::Phase::RESULT, RequestDisposition::NEW_REQUEST, {}, {}, false, observed};
          TransactionCommandBatch batch{3, active->client_id_, active->request_id_, active->request_fingerprint_, 0,
                                        {}};
          batch.session_action_ = control.close_ ? SessionAction::CLOSE : SessionAction::ACK;
          batch.acknowledged_through_ = control.acknowledged_through_;
          return WriteWork{
              WriteWork::Phase::PREPARE, RequestDisposition::NEW_REQUEST, CommandBatchCodec::Encode(batch), {}, false};
        });
      }
      if (active->work_ && active->work_->Ready()) {
        try {
          active->prepared_ = active->work_->Take();
          active->work_.reset();
        } catch (const std::invalid_argument &e) {
          active->work_.reset();
          FinishWrite(active, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
          continue;
        }
      }
      if (active->prepared_ && active->prepared_->phase_ == WriteWork::Phase::RESULT) {
        if (raft_node_->PublishedAppliedIndex() >= active->prepared_->observed_index_)
          FinishWrite(active, ClientResponseStatus::OK);
        continue;
      }
      if (active->prepared_ && !raft_node_->Busy()) {
        std::vector<ReplicatedLogEntry> entries{{1, 0, 0, EntryType::COMMAND_BATCH, active->prepared_->bytes_}};
        const auto first = raft_node_->ProposeBatch(entries);
        if (first) {
          active->proposal_index_ = first->first_index_;
          active->attempt_id_ = first->attempt_id_;
          active->proposal_offset_ = 0;
          active->prepared_.reset();
        }
      }
      continue;
    }
    if (active->window_ && active->request_id_ == 1 && active != opening) continue;
    // One session prepares against the preceding request's published state.
    if (!active->work_ && !active->plan_ && !active->prepared_ && !active->proposal_index_ &&
        clients_.at(active->client_id_).begin()->first != active->request_id_)
      continue;
    auto finish_result = [&](std::vector<std::byte> bytes) {
      const auto receipt = WriteResponseCodec::Decode(bytes);
      FinishWrite(active,
                  receipt.status_ == WriteStatus::COMMITTED ? ClientResponseStatus::COMMITTED
                                                            : ClientResponseStatus::DURABLE_REJECTED,
                  std::move(bytes));
    };
    auto reject = [&](const std::string &message) {
      TransactionCommandBatch batch{3, active->client_id_, active->request_id_, active->request_fingerprint_, 0, {}};
      batch.session_action_ = SessionAction::REJECT;
      batch.rejection_ = message.substr(0, 512);
      active->prepared_ = WriteWork{
          WriteWork::Phase::PREPARE, RequestDisposition::NEW_REQUEST, CommandBatchCodec::Encode(batch), {}, false};
    };
    if (active->work_ && active->work_->Ready()) {
      try {
        auto result = active->work_->Take();
        active->work_.reset();
        if (result.disposition_ != RequestDisposition::NEW_REQUEST || result.phase_ == WriteWork::Phase::RESULT) {
          if (result.disposition_ == RequestDisposition::RETRY_LAST) {
            if (WriteResponseCodec::Decode(result.bytes_).commit_index_ > raft_node_->PublishedAppliedIndex()) {
              active->prepared_ = std::move(result);
              continue;
            }
            finish_result(std::move(result.bytes_));
          } else if (active->window_ && (result.disposition_ == RequestDisposition::TOO_OLD ||
                                         result.disposition_ == RequestDisposition::CLOSED)) {
            FinishWrite(active, result.disposition_ == RequestDisposition::CLOSED
                                    ? ClientResponseStatus::SESSION_CLOSED
                                    : ClientResponseStatus::RESULT_EXPIRED);
          } else if (active->proposal_index_ != 0) {
            throw std::runtime_error("published proposal has no session result");
          } else {
            auto status = ClientResponseStatus::REJECTED;
            if (active->window_ && result.disposition_ == RequestDisposition::WINDOW_FULL)
              status = ClientResponseStatus::WINDOW_FULL;
            if (active->window_ && result.disposition_ == RequestDisposition::GAP) status = ClientResponseStatus::GAP;
            FinishWrite(active, status,
                        ErrorPayload(result.disposition_ == RequestDisposition::PAYLOAD_MISMATCH
                                         ? "request payload does not match request identity"
                                         : "SQL request id is old or contains a session sequence gap"));
          }
          continue;
        }
        if (result.phase_ == WriteWork::Phase::ANALYZE) {
          active->plan_ = std::make_shared<SqlWritePlan>(std::move(*result.plan_));
          if (active->plan_->scope_ == SqlWritePlan::Scope::CATALOG)
            catalog_writes_.insert(active->sequence_);
          else {
            auto &table = table_writes_[active->plan_->table_];
            ++table.plans_;
            if (active->plan_->scope_ == SqlWritePlan::Scope::TABLE) table.wide_.insert(active->sequence_);
          }
        } else if (result.stale_) {
          ReleaseWrite(active);  // next turn rebinds against the new workspace/schema
        } else {
          active->prepared_ = std::move(result);
        }
      } catch (const SqlRequestError &e) {
        active->work_.reset();
        if (active->proposal_index_ != 0) throw;
        if (active->window_)
          reject(e.what());
        else {
          FinishWrite(active, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
          continue;
        }
      } catch (...) {
        active->work_.reset();
        throw;
      }
    }
    if (auto result = raft_node_->TakeProposalResult(active->attempt_id_, active->proposal_offset_)) {
      active->attempt_id_ = active->proposal_index_ = 0;
      if (result->status_ == ProposalEntryStatus::Unavailable) {
        FinishWrite(active, ClientResponseStatus::UNAVAILABLE);
      } else if (result->status_ == ProposalEntryStatus::Rejected) {
        try {
          std::rethrow_exception(result->error_);
        } catch (const SqlRequestError &e) {
          if (active->window_)
            reject(e.what());
          else
            FinishWrite(active, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
        }
      }
      // Retryable entries keep their claims and session head until re-prepare.
      // A durable rejection likewise owns its claims until REJECT is published.
      continue;
    }
    if (active->prepared_ && active->prepared_->disposition_ == RequestDisposition::RETRY_LAST) {
      if (WriteResponseCodec::Decode(active->prepared_->bytes_).commit_index_ <= raft_node_->PublishedAppliedIndex())
        finish_result(std::move(active->prepared_->bytes_));
      continue;
    }
    if (active->work_) continue;
    if (active->proposal_index_ != 0) {
      if (raft_node_->PublishedAppliedIndex() >= active->proposal_index_) {
        if (active->plan_) ReleaseWrite(active);
        active->work_ = raft_node_->BusinessTasks().Submit(0, false, [state = state_machine_, active] {
          auto [disposition, bytes] = state->InspectRequest(active->client_id_, active->request_id_,
                                                            active->request_fingerprint_, active->window_);
          return WriteWork{WriteWork::Phase::RESULT, disposition, std::move(bytes), {}, false};
        });
      }
      continue;
    }
    if (active->prepared_) {
      const auto bytes =
          active->prepared_->bytes_.size() + LogCodec::FRAME_HEADER_BYTES + LogCodec::FRAME_BODY_FIXED_BYTES;
      if (bytes > maximum_bytes) {
        if (active->window_)
          reject("prepared command exceeds log batch capacity");
        else
          FinishWrite(active, ClientResponseStatus::REJECTED,
                      ErrorPayload("prepared command exceeds log batch capacity"));
      } else if (ready.size() < maximum_entries && bytes <= maximum_bytes - batch_bytes) {
        ready.push_back(active);
        batch_bytes += bytes;
      }
      continue;
    }
    if (!active->plan_) {
      if (active->blocker_ != 0) continue;
      if (!catalog_writes_.empty() && *catalog_writes_.begin() < active->sequence_) {
        active->blocker_ = *catalog_writes_.begin();
        writes_.at(active->blocker_)->waiters_.insert(active->sequence_);
        continue;
      }
      // Publish the previous analysis' scope before binding the next statement.
      // In particular INSERT after a queued CREATE must not bind a missing table.
      if (analysis_work_.lock()) continue;
      active->work_ = raft_node_->BusinessTasks().Submit(0, false, [state = state_machine_, active] {
        auto [disposition, bytes] = state->InspectRequest(active->client_id_, active->request_id_,
                                                          active->request_fingerprint_, active->window_);
        WriteWork result{WriteWork::Phase::ANALYZE, disposition, std::move(bytes), {}, false};
        if (disposition == RequestDisposition::NEW_REQUEST)
          result.plan_ =
              state->AnalyzeSql(active->sql_, active->client_id_, active->request_id_, active->request_fingerprint_);
        return result;
      });
      analysis_work_ = active->work_;
    } else if (AcquireWrite(active)) {
      active->work_ =
          raft_node_->BusinessTasks().Submit(0, false, [state = state_machine_, active, plan = active->plan_] {
            const auto first_prepare = active->perf_.accepted_ &&
                active->perf_first_prepare_start_.load(std::memory_order_relaxed) == 0;
            if (first_prepare) {
              active->perf_first_prepare_start_.store(NodePerformanceDiagnostic::Now(), std::memory_order_relaxed);
            }
            auto batch = state->PrepareSql(*plan, active->client_id_, active->request_id_, active->request_fingerprint_,
                                           active->command_limit_);
            WriteWork result{WriteWork::Phase::PREPARE, RequestDisposition::NEW_REQUEST, {}, {}, !batch.has_value()};
            if (batch) {
              if (active->window_) batch->format_version_ = 3;
              result.bytes_ = CommandBatchCodec::Encode(*batch);
              if (result.bytes_.size() > active->command_limit_)
                throw SqlRequestError("prepared command exceeds request capacity");
            }
            if (first_prepare) {
              active->perf_first_prepare_end_.store(NodePerformanceDiagnostic::Now(), std::memory_order_release);
            }
            return result;
          });
    }
  }
  if (!ready.empty() && !raft_node_->Busy()) {
    std::vector<ReplicatedLogEntry> entries;
    for (const auto &active : ready)
      entries.push_back({1, 0, 0, EntryType::COMMAND_BATCH, std::move(active->prepared_->bytes_)});
    const auto first = raft_node_->ProposeBatch(entries);
    if (!first) throw std::logic_error("proposal admission changed within protocol owner");
    for (size_t n = 0; n < ready.size(); ++n) {
      ready[n]->proposal_index_ = first->first_index_ + n;
      ready[n]->attempt_id_ = first->attempt_id_;
      ready[n]->proposal_offset_ = n;
      ready[n]->prepared_.reset();
      if (ready[n]->perf_.accepted_) ObservePerformanceWrite(*ready[n]);
    }
  }
}

void DistributedNode::MaybeCreateSnapshot() {
  if (raft_node_->SnapshotQuotaDeferred()) {
    if (!raft_node_->SnapshotCandidateBudgetAvailable()) {
      // Reclamation must run while foreground writes can use the pristine tail.
      snapshot_draining_ = false;
      return;
    }
    raft_node_->ClearSnapshotQuotaDeferred();
  }
  const bool export_deferred = raft_node_->SnapshotExportDeferred();
  const auto latest = raft_node_->LatestSnapshot();
  const auto boundary = latest ? latest->last_included_index_ : 0;
  snapshot_draining_ = !export_deferred && !raft_node_->SnapshotCaptured() && raft_node_->LeaderReady() &&
                       raft_node_->PublishedAppliedIndex() > boundary &&
                       raft_node_->PublishedAppliedIndex() - boundary >= config_.snapshot_threshold_entries_;
  if (raft_node_->Busy() || raft_node_->SnapshotInProgress()) return;
  const auto commit = raft_node_->CommitIndex();
  const auto applied = raft_node_->LastApplied();
  const auto published = raft_node_->PublishedAppliedIndex();
  const auto latest_snapshot = raft_node_->LatestSnapshot();
  const auto snapshot_index = latest_snapshot.has_value() ? latest_snapshot->last_included_index_ : 0;
  const auto checkpoint_index = state_machine_->PollCheckpoint();
  if (published - snapshot_index < config_.snapshot_threshold_entries_ &&
      published > checkpoint_index && published - checkpoint_index >= config_.snapshot_threshold_entries_) {
    if (published == raft_node_->LastLogIndex())
      state_machine_->RequestCheckpoint(published, raft_node_->LastLogTerm());
  }
  if (!export_deferred && writes_.empty() && commit == applied && applied == published &&
      raft_node_->LastLogIndex() == commit && published > snapshot_index &&
      published - snapshot_index >= config_.snapshot_threshold_entries_) {
    static_cast<void>(raft_node_->CreateSnapshot());
  }
}

void DistributedNode::ClientLoop() {
  struct Connection {
    Connection(int fd, std::shared_ptr<ResourceAccount> memory)
        : socket_(fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, std::move(memory)) {}
    FramedSocket socket_;
    std::optional<ClientRequestV1> request_;
    std::optional<RequestState> state_;
    std::optional<ClientResponseV1> response_;
  };
  std::list<Connection> connections;
  const auto poll_timeout_ms =
      static_cast<int>(std::min<uint64_t>(config_.tick_interval_ms_, std::max<uint64_t>(1, config_.client_idle_timeout_ms_ / 2)));
  while (running_) {
    std::vector<pollfd> descriptors{{client_listen_fd_, POLLIN, 0}, {client_wake_fd_, POLLIN, 0}};
    bool has_buffered_ready = false;
    for (auto &connection : connections) {
      const bool can_read = !connection.socket_.HasOutput() && !connection.request_;
      if (can_read && connection.socket_.HasBufferedInput()) has_buffered_ready = true;
      descriptors.push_back(
          {connection.socket_.Fd(), static_cast<short>(connection.socket_.HasOutput() ? POLLOUT : (can_read ? POLLIN : 0)), 0});
    }
    const auto ready = poll(descriptors.data(), descriptors.size(), has_buffered_ready ? 0 : poll_timeout_ms);
    if (ready < 0 && errno == EINTR) continue;
    if (ready < 0) {
      std::lock_guard lock(mutex_);
      const std::runtime_error error("client poll failed");
      fatal_error_ = std::make_exception_ptr(error);
      RecordFatal("client_poll", &error);
      break;
    }
    if (!running_) break;
    if (descriptors[1].revents & POLLIN) {
      uint64_t count;
      static_cast<void>(read(client_wake_fd_, &count, sizeof(count)));
    }
    size_t position = 2;
    bool advance_reads = false;
    const auto now = std::chrono::steady_clock::now();
    for (auto it = connections.begin(); it != connections.end();) {
      auto &connection = *it;
      const auto events = descriptors[position++].revents;
      bool closed = events & (POLLERR | POLLNVAL);
      // A disconnected caller must not turn an outstanding task into a poll
      // spin. Accepted work keeps its own executor/write-window ownership.
      closed |= (events & POLLHUP) && (connection.request_ || connection.socket_.HasOutput());
      try {
        if (!closed && !connection.request_ && !connection.socket_.HasOutput()) {
          const auto result = connection.socket_.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4);
          closed |= result == FramedSocket::Result::Closed;
          if (result == FramedSocket::Result::Ready) {
            connection.request_ = ClientProtocolCodec::DecodeRequest(connection.socket_.Input());
            connection.state_.emplace();
            connection.state_->charge_ = connection.socket_.Consume();
          } else if (connection.socket_.Partial()) {
            if (now - connection.socket_.Started() > std::chrono::milliseconds(config_.client_timeout_ms_)) closed = true;
          } else if (now - connection.socket_.LastActive() > std::chrono::milliseconds(config_.client_idle_timeout_ms_)) {
            closed = true;
          }
        }
      } catch (const std::exception &error) {
        std::clog << "CLIENT_CONNECTION_ERROR " << error.what() << '\n';
        closed = true;
      }
      try {
        advance_reads |= connection.request_ && std::holds_alternative<ClientReadRequestV1>(*connection.request_);
        if (!closed && connection.request_ && !connection.response_ && !connection.socket_.HasOutput())
          connection.response_ = StepRequest(*connection.request_, *connection.state_);
        if (!closed && connection.response_) {
          const auto bytes = 4096 + 3 * connection.response_->payload_.size();
          if (write_memory_->Reserve(bytes, false)) {
            ResourceCharge charge(write_memory_, bytes, false);
            auto output = ClientProtocolCodec::EncodeResponse(*connection.response_);
            charge.ShrinkTo(output.capacity());
            connection.socket_.Reply(std::move(output), std::move(charge));
            connection.response_.reset();
            connection.state_.reset();
          } else if (std::chrono::steady_clock::now() - connection.state_->start_ >
                     std::chrono::milliseconds(config_.client_timeout_ms_)) closed = true;
        }
      } catch (const std::exception &error) {
        std::lock_guard lock(mutex_);
        fatal_error_ = std::current_exception();
        RecordFatal("client_request_or_response", &error);
        closed = true;
      } catch (...) {
        std::lock_guard lock(mutex_);
        fatal_error_ = std::current_exception();
        RecordFatal("client_request_or_response", nullptr);
        closed = true;
      }
      try {
        if (!closed && connection.socket_.HasOutput()) {
          const auto result = connection.socket_.Send();
          closed |= result == FramedSocket::Result::Closed;
          if (result == FramedSocket::Result::Ready) {
            connection.request_.reset();
          }
          else if (std::chrono::steady_clock::now() - connection.socket_.OutputStarted() >
                   std::chrono::milliseconds(config_.client_timeout_ms_)) closed = true;
        }
      } catch (const std::exception &error) {
        // Socket send failures belong to this connection only.
        closed = true;
      }
      if (closed) it = connections.erase(it); else ++it;
    }
    // Collect the reads observed in this poll turn before closing the round.
    // A write-only turn adds no read-maintenance lock acquisition.
    if (advance_reads) {
      std::lock_guard lock(mutex_);
      try { StartReadRound(); }
      catch (const std::exception &error) {
        fatal_error_ = std::current_exception();
        RecordFatal("client_read_round_start", &error);
      } catch (...) {
        fatal_error_ = std::current_exception();
        RecordFatal("client_read_round_start", nullptr);
      }
    }
    if (descriptors[0].revents & POLLIN) {
      const auto fd = accept(client_listen_fd_, nullptr, nullptr);
      if (fd >= 0) {
        if (connections.size() < 128) connections.emplace_back(fd, write_memory_);
        else close(fd);
      }
    }
  }
  connections.clear();
  std::lock_guard lock(mutex_);
  CompleteReadRounds();
  StartReadRound();
}

auto DistributedNode::HandleRequest(const ClientRequestV1 &request) -> ClientResponseV1 {
  RequestState state;
  for (;;) {
    if (auto response = StepRequest(request, state)) return std::move(*response);
    std::unique_lock lock(mutex_);
    if (std::holds_alternative<ClientReadRequestV1>(request)) StartReadRound();
    state_changed_.wait_for(lock, std::chrono::milliseconds(config_.tick_interval_ms_));
  }
}

auto DistributedNode::StepRequest(const ClientRequestV1 &request, RequestState &state)
    -> std::optional<ClientResponseV1> {
  if (auto status = std::get_if<ClientStatusRequestV1>(&request)) return HandleStatus(*status);
  std::lock_guard lock(mutex_);
  if (const auto *read = std::get_if<ClientReadRequestV1>(&request);
      read && !state.read_ && std::chrono::steady_clock::now() - state.start_ >=
                                 std::chrono::milliseconds(config_.client_timeout_ms_)) {
    state.round_.reset();
    return MakeResponse(read->request_id_, ClientResponseStatus::TIMEOUT);
  }
  auto response = std::visit([&](const auto &value) -> std::optional<ClientResponseV1> {
    using T = std::decay_t<decltype(value)>;
    if constexpr (std::is_same_v<T, ClientWriteRequestV1>) return StepWrite(value, state);
    else if constexpr (std::is_same_v<T, ClientSessionRequestV2>) return StepSession(value, state.write_);
    else if constexpr (std::is_same_v<T, ClientReadRequestV1>) return StepRead(value, state);
    else return std::nullopt;
  }, request);
  const auto us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-state.start_).count();
  const auto id = std::visit([](const auto &value) { return value.request_id_; }, request);
  if (!response && us >= static_cast<int64_t>(config_.client_timeout_ms_ * 1000))
    response = MakeResponse(id, ClientResponseStatus::TIMEOUT);
  // Releasing one request must not cancel a confirmation needed by its peers.
  if (response) state.round_.reset();
  return response;
}

auto DistributedNode::MakeResponse(uint64_t request_id, ClientResponseStatus status,
                                   std::vector<std::byte> payload) const -> ClientResponseV1 {
  auto leader = raft_node_->LeaderId();
  std::string leader_address;
  if (leader == config_.node_id_) {
    leader_address = bound_client_endpoint_.ToString();
  } else if (leader.has_value()) {
    const auto peer = config_.peers_.find(*leader);
    if (peer != config_.peers_.end()) {
      leader_address = peer->second.client_endpoint_.ToString();
    }
  }
  if (status == ClientResponseStatus::UNAVAILABLE && payload.empty() && fatal_error_) {
    try {
      std::rethrow_exception(fatal_error_);
    } catch (const std::exception &error) {
      payload = ErrorPayload(error.what());
    } catch (...) {
      payload = ErrorPayload("node stopped after a non-standard exception");
    }
  }
  return {request_id,
          status,
          config_.node_id_,
          raft_node_->LeaderReady(),
          leader,
          std::move(leader_address),
          raft_node_->CurrentTerm(),
          raft_node_->CommitIndex(),
          raft_node_->LastApplied(),
          raft_node_->PublishedAppliedIndex(),
          raft_node_->SnapshotBaseIndex(),
          std::nullopt,
          std::move(payload)};
}

auto DistributedNode::HandleStatus(const ClientStatusRequestV1 &request) -> ClientResponseV1 {
  ClientResponseV1 response;
  std::shared_ptr<NodeStorage> storage;
  {
    std::lock_guard lock(mutex_);
    response = MakeResponse(request.request_id_,
                            fatal_error_ == nullptr ? ClientResponseStatus::OK : ClientResponseStatus::UNAVAILABLE);
    storage = local_storage_;
  }
  if (storage && request.storage_ && response.status_ == ClientResponseStatus::OK) {
    try {
      const auto usage = storage->Usage();
      const auto state = storage->State();
      const auto &d = usage.data_;
      const auto &m = usage.metadata_;
      const size_t retired_pending =
          state_machine_ && state_machine_->RetiredWorkspaces() ? state_machine_->RetiredWorkspaces()->PendingCount()
                                                                : 0;
      std::ostringstream json;
      json << "{\"storage_version\":1,\"data_capacity_bytes\":" << d.capacity_bytes_
           << ",\"data_committed_bytes\":" << d.committed_bytes_ << ",\"data_reserved_bytes\":" << d.reserved_bytes_
           << ",\"data_quarantined_bytes\":" << d.quarantined_bytes_ << ",\"data_free_bytes\":" << d.free_bytes_
           << ",\"metadata_descriptors\":" << m.descriptors_ << ",\"metadata_live_bodies\":" << m.live_bodies_
           << ",\"metadata_loads\":" << m.loads_ << ",\"metadata_evictions\":" << m.evictions_
           << ",\"scrub_data_bytes\":" << state.integrity_.data_bytes_
           << ",\"scrub_journal_bytes\":" << state.integrity_.journal_bytes_
           << ",\"scrub_passes\":" << state.integrity_.passes_ << ",\"scrub_yielded\":" << state.integrity_.yielded_
           << ",\"retired_workspaces_pending\":" << retired_pending
           << "}";
      response.payload_ = ErrorPayload(json.str());
    } catch (const std::exception &e) {
      response.status_ = ClientResponseStatus::UNAVAILABLE;
      response.payload_ = ErrorPayload(e.what());
    }
  }
  return response;
}

auto DistributedNode::StepWrite(const ClientWriteRequestV1 &request, RequestState &state)
    -> std::optional<ClientResponseV1> {
  if (request.window_ && request.acknowledged_through_ && !state.acknowledged_) {
    auto ack = StepSession({request.client_id_, request.request_id_, request.acknowledged_through_, false},
                           state.acknowledgement_);
    if (!ack) return std::nullopt;
    if (ack->status_ != ClientResponseStatus::OK) return ack;
    state.acknowledged_ = true;
    state.acknowledgement_.reset();
  }
  try {
    if (!state.fingerprint_) state.fingerprint_ = ComputeWriteIntentFingerprintV1(request.sql_);
  } catch (const std::exception &e) {
    return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
  }
  const auto &fingerprint = *state.fingerprint_;
  auto &mine = state.write_;
  if (mine && mine->response_) return *mine->response_;
  if (!running_ || fatal_error_) return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  if (!raft_node_->LeaderReady()) return MakeResponse(request.request_id_, ClientResponseStatus::NOT_LEADER);
  try {
    ReconcileActiveWrite();
    MaybeCreateSnapshot();
    auto existing = clients_.find(request.client_id_);
    bool can_add = true;
    if (auto control = control_work_.lock();
        control && control->client_id_ == request.client_id_ && control->control_->close_)
      can_add = false;
    if (existing != clients_.end()) {
      auto position = existing->second.find(request.request_id_);
      if (position != existing->second.end()) {
        auto active = writes_.at(position->second);
        if (!(active->request_fingerprint_ == fingerprint) || active->window_ != request.window_)
          return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED,
                              ErrorPayload("request payload does not match request identity"));
        mine = active;
      }
      can_add = can_add && request.window_ && writes_.at(existing->second.begin()->second)->window_ &&
                existing->second.size() < SessionTable::WINDOW_RESULTS;
    }
    if (!mine && can_add && !snapshot_draining_ && writes_.size() < config_.max_write_requests_) {
      const auto bytes = 4 * config_.max_write_command_bytes_ + request.sql_.size() * 4;
      if (bytes > config_.max_write_bytes_)
        return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED,
                            ErrorPayload("SQL exceeds write window capacity"));
      if (bytes <= config_.max_write_bytes_ - write_bytes_) {
        bool reserved;
        try {
          reserved = write_memory_->Reserve(bytes, false);
        } catch (const std::invalid_argument &e) {
          return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED, ErrorPayload(e.what()));
        }
        if (reserved) {
          ResourceCharge charge(write_memory_, bytes, false);
          mine = std::make_shared<ActiveWrite>();
          mine->sequence_ = ++next_write_;
          mine->client_id_ = request.client_id_;
          mine->request_id_ = request.request_id_;
          mine->request_fingerprint_ = fingerprint;
          mine->sql_ = request.sql_;
          if (performance_diagnostic_fd_ >= 0 && request.client_id_ == performance_diagnostic_client_) {
            mine->perf_ = {request.client_id_, request.request_id_, NodePerformanceDiagnostic::Now()};
          }
          mine->window_ = request.window_;
          mine->bytes_ = bytes;
          mine->command_limit_ = config_.max_write_command_bytes_;
          mine->charge_ = std::move(charge);
          mine->proposal_term_ = raft_node_->CurrentTerm();
          clients_[request.client_id_].emplace(request.request_id_, mine->sequence_);
          writes_.emplace(mine->sequence_, mine);
          write_bytes_ += bytes;
          ReconcileActiveWrite();
        }
      }
    }
  } catch (const std::exception &error) {
    fatal_error_ = std::current_exception();
    RecordFatal("client_write_reconcile_observation", &error);
    state_changed_.notify_all();
    return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  } catch (...) {
    fatal_error_ = std::current_exception();
    RecordFatal("client_write_reconcile_observation", nullptr);
    state_changed_.notify_all();
    return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  }
  if (mine && mine->response_) return *mine->response_;
  return std::nullopt;
}

auto DistributedNode::StepSession(const ClientSessionRequestV2 &request, std::shared_ptr<ActiveWrite> &mine)
    -> std::optional<ClientResponseV1> {
  if (mine && mine->response_) return *mine->response_;
  if (!running_ || fatal_error_) return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  if (!raft_node_->LeaderReady()) return MakeResponse(request.request_id_, ClientResponseStatus::NOT_LEADER);
  try {
    ReconcileActiveWrite();
    if (request.close_ && clients_.count(request.client_id_))
      return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED,
                          ErrorPayload("session still has in-flight writes"));
    if (!mine && control_work_.expired() && write_memory_->Reserve(4096, true)) {
      ResourceCharge charge(write_memory_, 4096, true);
      mine = std::make_shared<ActiveWrite>();
      mine->sequence_ = ++next_write_;
      mine->client_id_ = request.client_id_;
      mine->request_id_ = request.request_id_;
      mine->control_ = request;
      mine->window_ = true;
      mine->request_fingerprint_ = ComputeWriteIntentFingerprintV1("session control");
      mine->proposal_term_ = raft_node_->CurrentTerm();
      mine->charge_ = std::move(charge);
      writes_.emplace(mine->sequence_, mine);
      control_work_ = mine;
      ReconcileActiveWrite();
    }
  } catch (const std::exception &error) {
    fatal_error_ = std::current_exception();
    RecordFatal("client_session_reconcile_observation", &error);
    state_changed_.notify_all();
    return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  } catch (...) {
    fatal_error_ = std::current_exception();
    RecordFatal("client_session_reconcile_observation", nullptr);
    state_changed_.notify_all();
    return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  }
  if (mine && mine->response_) return *mine->response_;
  return std::nullopt;
}

void DistributedNode::CompleteReadRounds() {
  // Receive/Tick already hold mutex_ and notify clients after making progress.
  // Publish confirmations before that notification so StepRead can submit SQL
  // on its first wake, rather than transferring the index at the loop's end.
  for (auto it = read_rounds_.begin(); it != read_rounds_.end();) {
    auto round = it->second.lock();
    if (!round || !running_ || fatal_error_ || !raft_node_->LeaderReady() || round->term_ != raft_node_->CurrentTerm()) {
      if (round) round->obsolete_ = true;
      raft_node_->CancelReadIndex(it->first);
      it = read_rounds_.erase(it);
    } else if (auto index = raft_node_->TakeReadIndex(it->first)) {
      round->index_ = *index;
      it = read_rounds_.erase(it);
    } else ++it;
  }
}

void DistributedNode::StartReadRound() {
  if (!open_read_round_) return;
  if (open_read_round_.use_count() == 1 || !running_ || fatal_error_ || !raft_node_->LeaderReady() ||
      open_read_round_->term_ != raft_node_->CurrentTerm()) {
    open_read_round_->obsolete_ = true;
    open_read_round_.reset();
    return;
  }
  if (!raft_node_->Busy()) {
    const auto context = next_read_context_ + 1;
    if (raft_node_->StartReadIndex(context)) {
      next_read_context_ = context;
      read_rounds_.emplace(context, open_read_round_);
      open_read_round_.reset();
    }
  }
}

auto DistributedNode::StepRead(const ClientReadRequestV1 &request, RequestState &state)
    -> std::optional<ClientResponseV1> {
  if (!running_ || fatal_error_) return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
  const bool linear = request.consistency_ == ClientReadConsistency::LINEARIZABLE;
  if (linear && (!raft_node_->LeaderReady() || (state.round_ &&
      (state.round_->obsolete_ || state.round_->term_ != raft_node_->CurrentTerm()))))
    return MakeResponse(request.request_id_, ClientResponseStatus::NOT_LEADER);
  if (linear && !state.round_) {
    if (open_read_round_ && open_read_round_->term_ != raft_node_->CurrentTerm()) {
      open_read_round_->obsolete_ = true;
      open_read_round_.reset();
    }
    if (!open_read_round_) {
      open_read_round_ = std::make_shared<ReadRound>();
      open_read_round_->term_ = raft_node_->CurrentTerm();
    }
    state.round_ = open_read_round_;
  }
  if (linear && !state.round_->index_) return std::nullopt;
  const uint64_t index = linear ? *state.round_->index_ : 0;
  if (raft_node_->PublishedAppliedIndex() >= index && !state.read_) {
    state.read_ = raft_node_->BusinessTasks().Submit(
        request.sql_.size() + ClientQueryResultCodec::MAX_RESULT_BYTES, false,
        [owner = state_machine_, fault_slot = read_fault_slot_, sql = request.sql_, index] {
          try {
            return owner->ExecuteReadSql(sql, index);
          } catch (const SqlRequestError &) {
            throw;
          } catch (...) {
            const auto err = std::current_exception();
            if (!IsNonFatalStorageOutcome(err, fault_slot->stopping_.load(std::memory_order_acquire))) {
              std::lock_guard lock(fault_slot->mutex_);
              if (!fault_slot->error_) fault_slot->error_ = err;
            }
            throw;
          }
        });
  }
  if (state.read_ && state.read_->Ready()) {
    try {
      if (!state.completed_) state.completed_ = state.read_->Take();
      if (raft_node_->PublishedAppliedIndex() >= state.completed_->index_) {
        auto response = MakeResponse(request.request_id_, ClientResponseStatus::OK,
                                     std::move(state.completed_->payload_));
        response.read_timestamp_ = state.completed_->index_;
        return response;
      }
    } catch (const SqlRequestError &error) {
      return MakeResponse(request.request_id_, ClientResponseStatus::REJECTED, ErrorPayload(error.what()));
    } catch (...) {
      const auto error = std::current_exception();
      if (!IsNonFatalStorageOutcome(error, stopping_.load(std::memory_order_acquire))) {
        fatal_error_ = error;
        try {
          std::rethrow_exception(error);
        } catch (const std::exception &e) {
          RecordFatal("client_read", &e);
        } catch (...) {
          RecordFatal("client_read", nullptr);
        }
      }
      return MakeResponse(request.request_id_, ClientResponseStatus::UNAVAILABLE);
    }
  }
  return std::nullopt;
}

auto DistributedNode::ClientEndpoint() const -> TcpEndpoint {
  std::lock_guard lock(mutex_);
  return bound_client_endpoint_;
}

auto DistributedNode::RaftEndpoint() const -> TcpEndpoint { return transport_->ListenEndpoint(); }

}  // namespace bustub
