//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// single_node_sql_runtime.cpp
//
//===----------------------------------------------------------------------===//

#include "recovery/single_node_runtime.h"

#include <stdexcept>

#include "concurrency/transaction_manager.h"
#include "distributed/request_fingerprint.h"
#include "distributed/sql_command_preparer.h"

namespace bustub {

auto SingleNodeCommandRuntime::CommitSql(const std::string &sql, uint64_t client_id, uint64_t request_id)
    -> std::vector<std::byte> {
  const auto request_fingerprint = ComputeWriteIntentFingerprintV1(sql);
  std::lock_guard write_lock(write_mutex_);
  {
    auto visible = visibility_.LockShared();
    const auto disposition = recovered_->sessions_->Classify(client_id, request_id, request_fingerprint);
    if (disposition == RequestDisposition::RETRY_LAST) {
      const auto response = recovered_->sessions_->GetLastResponse(client_id);
      if (!response.has_value()) {
        throw std::runtime_error("retry session has no committed response");
      }
      return *response;
    }
    if (disposition == RequestDisposition::PAYLOAD_MISMATCH) {
      throw std::runtime_error("request payload does not match request identity");
    }
    if (disposition != RequestDisposition::NEW_REQUEST) {
      throw std::runtime_error("SQL request id is old or contains a session sequence gap");
    }
  }
  TransactionManager reader;
  reader.catalog_ = recovered_->catalog_.get();
  auto *transaction = reader.BeginReadAt(state_machine_->PublishedAppliedIndex());
  TransactionCommandBatch batch;
  try {
    ExecutorContext context(transaction, recovered_->catalog_.get(), recovered_->buffer_pool_manager_.get(), &reader,
                            nullptr, false);
    SortOptions sort_options{};
    sort_options.temp_dir_ = node_directory_->TempDirectory();
    storage_->CreateDirectories(sort_options.temp_dir_);
    context.SetSortOptions(std::move(sort_options));
    batch = SqlCommandPreparer(&context).Prepare(sql, client_id, request_id, request_fingerprint);
    reader.EndRead(transaction);
  } catch (...) {
    reader.Abort(transaction);
    throw;
  }
  return CommitLocked(batch);
}

}  // namespace bustub
