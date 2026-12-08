//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// external_merge_sort_executor.h
//
// Identification: src/include/execution/executors/external_merge_sort_executor.h
//
// Copyright (c) 2015-2024, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <vector>
#include "common/config.h"
#include "common/exception.h"
#include "common/macros.h"
#include "execution/execution_common.h"
#include "execution/executors/abstract_executor.h"
#include "execution/plans/sort_plan.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * ExternalMergeSortExecutor executes an external merge sort using bounded memory
 * and unlinked node-local temporary files (never allocating persistent BPM pages).
 */
template <size_t K>
class ExternalMergeSortExecutor : public AbstractExecutor {
 public:
  ExternalMergeSortExecutor(ExecutorContext *exec_ctx, const SortPlanNode *plan,
                            std::unique_ptr<AbstractExecutor> &&child_executor);

  ~ExternalMergeSortExecutor() override;

  /** Initialize the external merge sort */
  void Init() override;

  /**
   * Yield the next tuple from the external merge sort.
   * @param[out] tuple The next tuple produced by the external merge sort.
   * @param[out] rid The next tuple RID produced by the external merge sort.
   * @return `true` if a tuple was produced, `false` if there are no more tuples
   */
  auto Next(Tuple *tuple, RID *rid) -> bool override;

  /** @return The output schema for the external merge sort */
  auto GetOutputSchema() const -> const Schema & override { return plan_->OutputSchema(); }

  /** Peak active temporary spill bytes observed during the most recent Init()/Next() lifecycle (for testing/metrics). */
  auto PeakSpillBytes() const -> uint64_t { return peak_spill_bytes_; }

  /** Number of initial sorted runs flushed to disk during the most recent Init() (0 if in-memory fast path). */
  auto InitialRunCount() const -> size_t { return initial_run_count_; }

  /** Number of intermediate multi-pass merge rounds executed during the most recent Init(). */
  auto MergePassCount() const -> size_t { return merge_pass_count_; }

 private:
  class TempSortFile {
   public:
    TempSortFile() = default;
    explicit TempSortFile(int fd) : fd_(fd) {}
    ~TempSortFile();

    TempSortFile(const TempSortFile &) = delete;
    auto operator=(const TempSortFile &) -> TempSortFile & = delete;

    TempSortFile(TempSortFile &&other) noexcept;
    auto operator=(TempSortFile &&other) noexcept -> TempSortFile &;

    static auto Create(const std::filesystem::path &dir) -> TempSortFile;

    auto IsOpen() const -> bool { return fd_ >= 0; }
    auto Size() const -> uint64_t { return size_; }

    void WriteAll(const void *data, size_t len);
    void PreadExact(void *data, size_t len, uint64_t offset) const;
    void Close() noexcept;

   private:
    int fd_{-1};
    uint64_t size_{0};
  };

  struct RunRange {
    uint64_t offset_{0};
    uint64_t length_{0};
  };

  class RunReader {
   public:
    RunReader(const TempSortFile *file, RunRange range, size_t buf_bytes);

    auto HasMore() const -> bool { return buf_pos_ < buf_len_ || next_offset_ < end_offset_; }
    auto NextTuple(Tuple *out) -> bool;

   private:
    void ReadExact(void *dst, size_t n);

    const TempSortFile *file_{nullptr};
    uint64_t next_offset_{0};
    uint64_t end_offset_{0};
    std::vector<char> buf_;
    size_t buf_pos_{0};
    size_t buf_len_{0};
  };

  struct HeapItem {
    SortEntry entry_;
    size_t run_idx_{0};
  };

  struct HeapCompare {
    const TupleComparator *cmp_{nullptr};
    auto operator()(const HeapItem &a, const HeapItem &b) const -> bool { return (*cmp_)(b.entry_, a.entry_); }
  };

  void ResetState() noexcept;

  /** The sort plan node to be executed */
  const SortPlanNode *plan_;

  /** Compares tuples based on the order-bys */
  TupleComparator cmp_;

  std::unique_ptr<AbstractExecutor> child_executor_;

  // In-memory fast path state (used when all input fits in memory_budget_bytes_).
  std::vector<Tuple> in_memory_tuples_;
  size_t in_memory_idx_{0};

  // Spilled streaming K-way merge state.
  TempSortFile active_file_;
  std::vector<RunRange> runs_;
  std::vector<RunReader> readers_;
  std::vector<HeapItem> merge_heap_;
  uint64_t active_spill_bytes_{0};

  // Diagnostics / test inspection counters.
  uint64_t peak_spill_bytes_{0};
  size_t initial_run_count_{0};
  size_t merge_pass_count_{0};
};

}  // namespace bustub
