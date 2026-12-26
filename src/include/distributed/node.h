//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// node.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>  // NOLINT(build/c++11)
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>  // NOLINT(build/c++11)
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>  // NOLINT(build/c++11)
#include <vector>

#include "distributed/client_protocol.h"
#include "distributed/node_performance_diagnostic.h"
#include "distributed/node_diagnostic.h"
#include "distributed/raft_state_machine.h"
#include "raft/object_storage.h"
#include "raft/raft_node.h"
#include "raft/tcp_transport.h"

namespace bustub {

struct DistributedPeerConfig {
  TcpEndpoint raft_endpoint_;
  TcpEndpoint client_endpoint_;
};

struct PageCacheDeployment {
  uint32_t pages_per_object_;
  BufferPoolOptions cache_;
};
struct RaftObjectDeployment {
  NodeStorageOptions storage_;
  uint64_t space_;
  RaftObjectOptions raft_;
  // Object nodes require explicit A page geometry/cache budgets from S9.1c.
  std::optional<PageCacheDeployment> pages_{std::nullopt};
};

struct DistributedNodeConfig {
  NodeId node_id_{0};
  std::string group_id_;
  std::filesystem::path data_directory_;
  TcpEndpoint raft_listen_;
  TcpEndpoint client_listen_;
  std::map<NodeId, DistributedPeerConfig> peers_;
  uint64_t election_timeout_min_ms_{300};
  uint64_t election_timeout_max_ms_{600};
  uint64_t heartbeat_interval_ms_{50};
  uint64_t tick_interval_ms_{10};
  uint64_t client_timeout_ms_{5000};
  size_t buffer_pool_size_{128};
  uint64_t snapshot_threshold_entries_{10000};
  // Explicitly provisioned device/namespace. Empty preserves existing file deployments.
  std::optional<RaftObjectDeployment> object_storage_{std::nullopt};

  // The whole window includes blocked, executing and completed-but-unconsumed requests.
  size_t max_write_requests_{32};
  size_t max_write_bytes_{32U * 1024U * 1024U};
  size_t max_write_command_bytes_{1024U * 1024U};
  uint64_t client_idle_timeout_ms_{60000};

  void Validate() const;
};

/** Production assembly for one static BusTub Raft node and its stable client endpoint. */
class DistributedNode {
  friend class DistributedNodeTestPeer;
 public:
  static auto Open(DistributedNodeConfig config, std::shared_ptr<DurableStorage> storage = nullptr)
      -> std::unique_ptr<DistributedNode>;
  ~DistributedNode();

  void Start();
  void Stop();
  void FlushFatalDiagnostic() noexcept;
  auto DumpPerformanceDiagnostic() -> bool;
  auto HandleRequest(const ClientRequestV1 &request) -> ClientResponseV1;

  auto ClientEndpoint() const -> TcpEndpoint;
  auto RaftEndpoint() const -> TcpEndpoint;
  auto IsRunning() const -> bool { return running_.load(); }
  auto HasFatalError() const -> bool;

 private:
  DistributedNode(DistributedNodeConfig config, std::shared_ptr<DurableStorage> storage);
  void Initialize();
  void RecordFatal(const char *boundary, const std::exception *error) noexcept;
  void TickLoop();
  void ClientLoop();
  void Wake();
  void NotifyClients();
  void CompleteReadRounds();
  void StartReadRound();
  void MaybeCreateSnapshot();
  void ReconcileActiveWrite();
  struct ActiveWrite;
  void ObservePerformanceWrite(ActiveWrite &active);
  auto AcquireWrite(const std::shared_ptr<ActiveWrite> &active) -> bool;
  void ReleaseWrite(const std::shared_ptr<ActiveWrite> &active);
  void FinishWrite(const std::shared_ptr<ActiveWrite> &active, ClientResponseStatus status,
                   std::vector<std::byte> bytes = {});

  // A round closes when Raft accepts it. Only requests already holding it may
  // use its confirmation; later requests need a fresh majority acknowledgement.
  struct ReadRound {
    uint64_t term_;
    std::optional<uint64_t> index_;
    bool obsolete_{false};
  };
  struct RequestState {
    std::chrono::steady_clock::time_point start_{std::chrono::steady_clock::now()};
    std::shared_ptr<ActiveWrite> write_, acknowledgement_;
    std::optional<RequestFingerprintV1> fingerprint_;
    bool acknowledged_{false};
    std::shared_ptr<ReadRound> round_;
    std::shared_ptr<TaskExecutor::Result<PublishedSqlRead>> read_;
    std::optional<PublishedSqlRead> completed_;
    ResourceCharge charge_;
  };
  auto StepRequest(const ClientRequestV1 &request, RequestState &state) -> std::optional<ClientResponseV1>;
  auto StepWrite(const ClientWriteRequestV1 &request, RequestState &state) -> std::optional<ClientResponseV1>;
  auto StepSession(const ClientSessionRequestV2 &request, std::shared_ptr<ActiveWrite> &mine)
      -> std::optional<ClientResponseV1>;
  auto StepRead(const ClientReadRequestV1 &request, RequestState &state) -> std::optional<ClientResponseV1>;
  auto HandleStatus(const ClientStatusRequestV1 &request) -> ClientResponseV1;
  auto MakeResponse(uint64_t request_id, ClientResponseStatus status, std::vector<std::byte> payload = {}) const
      -> ClientResponseV1;

  DistributedNodeConfig config_;
  std::shared_ptr<DurableStorage> storage_;
  std::shared_ptr<NodeStorage> local_storage_;
  std::shared_ptr<RaftObjectStorage> object_storage_;
  bool storage_draining_{false};
  std::unique_ptr<NodeDirectory> directory_;
  std::shared_ptr<TcpRaftTransport> transport_;
  std::shared_ptr<BusTubRaftStateMachine> state_machine_;

  mutable std::mutex mutex_;
  std::condition_variable state_changed_;
  std::exception_ptr fatal_error_;
  NodeFatalDiagnostic first_fatal_;
  int fatal_diagnostic_fd_{-1};
  struct WriteWork {
    enum class Phase { ANALYZE, PREPARE, RESULT };
    Phase phase_;
    RequestDisposition disposition_{RequestDisposition::NEW_REQUEST};
    std::vector<std::byte> bytes_;
    std::optional<SqlWritePlan> plan_;
    bool stale_{false};
    uint64_t observed_index_{0};
  };
  std::weak_ptr<TaskExecutor::Result<WriteWork>> analysis_work_;
  struct ActiveWrite {
    uint64_t sequence_, client_id_, request_id_;
    RequestFingerprintV1 request_fingerprint_;
    std::string sql_;
    size_t bytes_{0}, command_limit_{0};
    ResourceCharge charge_;
    uint64_t proposal_index_{0}, proposal_term_{0}, attempt_id_{0};
    size_t proposal_offset_{0};
    NodeWriteSample perf_{};
    std::atomic<uint64_t> perf_first_prepare_start_{0}, perf_first_prepare_end_{0};
    bool claimed_{false};
    bool window_{false};
    std::optional<ClientSessionRequestV2> control_;
    uint64_t blocker_{0};
    std::set<uint64_t> waiters_;
    std::shared_ptr<const SqlWritePlan> plan_;
    std::shared_ptr<TaskExecutor::Result<WriteWork>> work_;
    std::optional<WriteWork> prepared_;
    std::optional<ClientResponseV1> response_;
  };
  struct TableWrites {
    size_t plans_{0};
    uint64_t wide_owner_{0};
    std::unordered_map<std::string, uint64_t> keys_;
    std::set<uint64_t> active_, wide_;
  };
  std::map<uint64_t, std::shared_ptr<ActiveWrite>> writes_;
  std::unordered_map<uint64_t, std::map<uint64_t, uint64_t>> clients_;
  std::weak_ptr<ActiveWrite> control_work_;
  std::unordered_map<table_oid_t, TableWrites> table_writes_;
  std::set<uint64_t> catalog_writes_;
  NodePerformanceDiagnostic performance_diagnostic_;
  uint64_t performance_diagnostic_client_{0};
  int performance_diagnostic_fd_{-1};
  const P3DiagnosticSelection *performance_selection_{nullptr};
  uint64_t next_write_{0};
  size_t write_bytes_{0};
  std::shared_ptr<ResourceAccount> write_memory_;
  bool snapshot_draining_{false};
  uint64_t next_read_context_{0};
  std::shared_ptr<ReadRound> open_read_round_;
  std::map<uint64_t, std::weak_ptr<ReadRound>> read_rounds_;
  int client_wake_fd_{-1};
  uint64_t logical_now_ms_{0};
  std::atomic<bool> work_ready_{false};
  int client_listen_fd_{-1};
  TcpEndpoint bound_client_endpoint_;
  struct ReadFaultSlot {
    std::mutex mutex_;
    std::exception_ptr error_;
    std::atomic<bool> stopping_{false};
  };
  std::shared_ptr<ReadFaultSlot> read_fault_slot_{std::make_shared<ReadFaultSlot>()};
  std::atomic<bool> running_{false};
  std::atomic<bool> stopping_{false};
  std::thread tick_thread_;
  std::thread client_thread_;
  // Destroy executors before their completion wake-up targets, including when
  // Stop's protocol drain reports a storage failure.
  std::unique_ptr<RaftNode> raft_node_;
};

}  // namespace bustub
