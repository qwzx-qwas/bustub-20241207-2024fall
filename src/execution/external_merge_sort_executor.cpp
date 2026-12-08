//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// external_merge_sort_executor.cpp
//
// Identification: src/execution/external_merge_sort_executor.cpp
//
// Copyright (c) 2015-2024, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/external_merge_sort_executor.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "execution/executor_context.h"
#include "execution/plans/sort_plan.h"

namespace bustub {

namespace {

auto EstimateSortEntryBytes(const SortEntry &entry) -> size_t {
  size_t bytes = sizeof(SortEntry) + entry.second.GetLength() + sizeof(uint32_t);
  for (const auto &val : entry.first) {
    bytes += sizeof(Value);
    if (val.GetTypeId() == TypeId::VARCHAR && !val.IsNull()) {
      bytes += val.GetStorageSize();
    }
  }
  return bytes;
}

class BufferedRunWriter {
 public:
  template <typename FileT>
  BufferedRunWriter(FileT *file, size_t buf_bytes, uint64_t *active_spill_bytes, uint64_t max_spill_bytes,
                    uint64_t *peak_spill_bytes)
      : write_fn_([file](const void *p, size_t n) { file->WriteAll(p, n); }),
        file_size_fn_([file]() -> uint64_t { return file->Size(); }),
        buf_cap_(std::max<size_t>(512, buf_bytes)),
        active_spill_bytes_(active_spill_bytes),
        max_spill_bytes_(max_spill_bytes),
        peak_spill_bytes_(peak_spill_bytes) {
    buf_.reserve(buf_cap_);
  }

  auto CurrentOffset() const -> uint64_t { return file_size_fn_() + buf_.size(); }

  void AppendTuple(const Tuple &tuple) {
    const uint32_t len = tuple.GetLength();
    const uint64_t rec_bytes = sizeof(uint32_t) + static_cast<uint64_t>(len);
    if (rec_bytes > max_spill_bytes_ || *active_spill_bytes_ > max_spill_bytes_ - rec_bytes) {
      throw Exception(ExceptionType::OUT_OF_RANGE, "external merge sort spill budget exceeded");
    }
    *active_spill_bytes_ += rec_bytes;
    if (*active_spill_bytes_ > *peak_spill_bytes_) {
      *peak_spill_bytes_ = *active_spill_bytes_;
    }

    if (buf_.size() + rec_bytes > buf_cap_) {
      Flush();
    }
    if (rec_bytes > buf_cap_) {
      write_fn_(&len, sizeof(uint32_t));
      if (len > 0) {
        write_fn_(tuple.GetData(), len);
      }
      return;
    }
    const auto *len_ptr = reinterpret_cast<const char *>(&len);
    buf_.insert(buf_.end(), len_ptr, len_ptr + sizeof(uint32_t));
    if (len > 0) {
      const auto *data_ptr = tuple.GetData();
      buf_.insert(buf_.end(), data_ptr, data_ptr + len);
    }
  }

  void Flush() {
    if (!buf_.empty()) {
      write_fn_(buf_.data(), buf_.size());
      buf_.clear();
    }
  }

 private:
  std::function<void(const void *, size_t)> write_fn_;
  std::function<uint64_t()> file_size_fn_;
  size_t buf_cap_{4096};
  std::vector<char> buf_;
  uint64_t *active_spill_bytes_{nullptr};
  uint64_t max_spill_bytes_{0};
  uint64_t *peak_spill_bytes_{nullptr};
};

}  // namespace

//===----------------------------------------------------------------------===//
// TempSortFile
//===----------------------------------------------------------------------===//

template <size_t K>
ExternalMergeSortExecutor<K>::TempSortFile::~TempSortFile() {
  Close();
}

template <size_t K>
ExternalMergeSortExecutor<K>::TempSortFile::TempSortFile(TempSortFile &&other) noexcept
    : fd_(other.fd_), size_(other.size_) {
  other.fd_ = -1;
  other.size_ = 0;
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::TempSortFile::operator=(TempSortFile &&other) noexcept -> TempSortFile & {
  if (this != &other) {
    Close();
    fd_ = other.fd_;
    size_ = other.size_;
    other.fd_ = -1;
    other.size_ = 0;
  }
  return *this;
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::TempSortFile::Create(const std::filesystem::path &dir) -> TempSortFile {
  std::error_code ec;
  std::filesystem::path target_dir = dir;
  if (target_dir.empty()) {
    target_dir = std::filesystem::temp_directory_path(ec);
    if (ec) {
      throw ExecutionException("failed to resolve system temp directory: " + ec.message());
    }
  }
  std::filesystem::create_directories(target_dir, ec);
  if (ec || !std::filesystem::is_directory(target_dir, ec) || ec) {
    throw ExecutionException("failed to prepare sort temp directory '" + target_dir.string() + "': " + ec.message());
  }

  int fd = -1;
#ifdef O_TMPFILE
  fd = ::open(target_dir.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
  if (fd >= 0) {
    return TempSortFile(fd);
  }
  const int open_err = errno;
  if (open_err != EOPNOTSUPP && open_err != EINVAL && open_err != EISDIR) {
    throw ExecutionException("failed to open O_TMPFILE sort file in '" + target_dir.string() +
                             "': " + std::strerror(open_err));
  }
#endif

  std::string tmpl = (target_dir / "bustub_sort_XXXXXX").string();
  std::vector<char> tmpl_buf(tmpl.begin(), tmpl.end());
  tmpl_buf.push_back('\0');
  fd = ::mkostemp(tmpl_buf.data(), O_CLOEXEC);
  if (fd < 0) {
    const int err = errno;
    throw ExecutionException("failed to create temp sort file in '" + target_dir.string() + "': " + std::strerror(err));
  }
  // Unlink immediately while holding the open FD so crashes/exceptions leave zero files on disk.
  (void)::unlink(tmpl_buf.data());
  return TempSortFile(fd);
}

template <size_t K>
void ExternalMergeSortExecutor<K>::TempSortFile::WriteAll(const void *data, size_t len) {
  if (fd_ < 0) {
    throw ExecutionException("attempted to write to a closed temp sort file");
  }
  const auto *ptr = static_cast<const char *>(data);
  size_t written = 0;
  while (written < len) {
    const ssize_t n = ::write(fd_, ptr + written, len - written);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      const int err = errno;
      throw ExecutionException(std::string("temp sort file write failed: ") + std::strerror(err));
    }
    if (n == 0) {
      throw ExecutionException("temp sort file short write (0 bytes written)");
    }
    written += static_cast<size_t>(n);
    size_ += static_cast<uint64_t>(n);
  }
}

template <size_t K>
void ExternalMergeSortExecutor<K>::TempSortFile::PreadExact(void *data, size_t len, uint64_t offset) const {
  if (fd_ < 0) {
    throw ExecutionException("attempted to read from a closed temp sort file");
  }
  auto *ptr = static_cast<char *>(data);
  size_t got = 0;
  while (got < len) {
    const ssize_t n = ::pread(fd_, ptr + got, len - got, static_cast<off_t>(offset + got));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      const int err = errno;
      throw ExecutionException(std::string("temp sort file pread failed: ") + std::strerror(err));
    }
    if (n == 0) {
      throw ExecutionException("unexpected EOF reading temp sort file");
    }
    got += static_cast<size_t>(n);
  }
}

template <size_t K>
void ExternalMergeSortExecutor<K>::TempSortFile::Close() noexcept {
  if (fd_ >= 0) {
    (void)::close(fd_);
    fd_ = -1;
  }
  size_ = 0;
}

//===----------------------------------------------------------------------===//
// RunReader
//===----------------------------------------------------------------------===//

template <size_t K>
ExternalMergeSortExecutor<K>::RunReader::RunReader(const TempSortFile *file, RunRange range, size_t buf_bytes)
    : file_(file),
      next_offset_(range.offset_),
      end_offset_(range.offset_ + range.length_),
      buf_(std::max<size_t>(512, buf_bytes)) {}

template <size_t K>
void ExternalMergeSortExecutor<K>::RunReader::ReadExact(void *dst, size_t n) {
  auto *out = static_cast<char *>(dst);
  while (n > 0) {
    if (buf_pos_ < buf_len_) {
      const size_t take = std::min(n, buf_len_ - buf_pos_);
      std::memcpy(out, buf_.data() + buf_pos_, take);
      buf_pos_ += take;
      out += take;
      n -= take;
      continue;
    }
    if (next_offset_ >= end_offset_) {
      throw ExecutionException("truncated sort run record");
    }
    const uint64_t remaining = end_offset_ - next_offset_;
    if (n > remaining) {
      throw ExecutionException("sort run record exceeds run boundary");
    }
    // Bypass internal buffer for records larger than buf_.size() so oversized VARCHAR tuples work under tiny budgets.
    if (n >= buf_.size()) {
      file_->PreadExact(out, n, next_offset_);
      next_offset_ += n;
      out += n;
      n = 0;
      break;
    }
    const size_t to_read = static_cast<size_t>(std::min<uint64_t>(buf_.size(), remaining));
    file_->PreadExact(buf_.data(), to_read, next_offset_);
    next_offset_ += to_read;
    buf_pos_ = 0;
    buf_len_ = to_read;
  }
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::RunReader::NextTuple(Tuple *out) -> bool {
  if (!HasMore()) {
    return false;
  }
  uint32_t len = 0;
  ReadExact(&len, sizeof(uint32_t));
  if (len == 0) {
    *out = Tuple(RID{}, nullptr, 0);
    return true;
  }
  std::vector<char> payload(len);
  ReadExact(payload.data(), len);
  *out = Tuple(RID{}, payload.data(), len);
  return true;
}

//===----------------------------------------------------------------------===//
// ExternalMergeSortExecutor
//===----------------------------------------------------------------------===//

template <size_t K>
ExternalMergeSortExecutor<K>::ExternalMergeSortExecutor(ExecutorContext *exec_ctx, const SortPlanNode *plan,
                                                        std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), cmp_(plan->GetOrderBy()), child_executor_(std::move(child_executor)) {}

template <size_t K>
ExternalMergeSortExecutor<K>::~ExternalMergeSortExecutor() {
  ResetState();
}

template <size_t K>
void ExternalMergeSortExecutor<K>::ResetState() noexcept {
  in_memory_tuples_.clear();
  in_memory_idx_ = 0;
  merge_heap_.clear();
  readers_.clear();
  runs_.clear();
  active_file_.Close();
  active_spill_bytes_ = 0;
}

template <size_t K>
void ExternalMergeSortExecutor<K>::Init() {
  ResetState();
  peak_spill_bytes_ = 0;
  initial_run_count_ = 0;
  merge_pass_count_ = 0;

  child_executor_->Init();
  const Schema &schema = child_executor_->GetOutputSchema();
  const auto &order_bys = plan_->GetOrderBy();

  const SortOptions options = exec_ctx_ != nullptr ? exec_ctx_->GetSortOptions() : SortOptions{};
  const size_t budget = std::max<size_t>(1024, options.memory_budget_bytes_);
  const uint64_t max_spill_bytes = options.max_spill_bytes_;
  const size_t min_run_buf = std::min<size_t>(4096, std::max<size_t>(512, budget / 4));

  try {
    std::vector<SortEntry> current_run;
    size_t current_bytes = 0;
    std::optional<BufferedRunWriter> initial_writer;

    auto flush_initial_run = [&]() {
      if (current_run.empty()) {
        return;
      }
      std::sort(current_run.begin(), current_run.end(), cmp_);
      if (!active_file_.IsOpen()) {
        // Check spill budget before opening the temp file if max_spill_bytes == 0.
        const uint64_t first_rec = sizeof(uint32_t) + static_cast<uint64_t>(current_run.front().second.GetLength());
        if (first_rec > max_spill_bytes) {
          throw Exception(ExceptionType::OUT_OF_RANGE, "external merge sort spill budget exceeded");
        }
        active_file_ = TempSortFile::Create(options.temp_dir_);
        initial_writer.emplace(&active_file_, min_run_buf, &active_spill_bytes_, max_spill_bytes, &peak_spill_bytes_);
      }
      const uint64_t run_start = initial_writer->CurrentOffset();
      for (const auto &entry : current_run) {
        initial_writer->AppendTuple(entry.second);
      }
      const uint64_t run_end = initial_writer->CurrentOffset();
      runs_.push_back({run_start, run_end - run_start});
      ++initial_run_count_;
      current_run.clear();
      current_bytes = 0;
    };

    Tuple tuple;
    RID rid;
    while (child_executor_->Next(&tuple, &rid)) {
      SortKey key = GenerateSortKey(tuple, order_bys, schema);
      SortEntry entry{std::move(key), std::move(tuple)};
      const size_t entry_bytes = EstimateSortEntryBytes(entry);
      // Always accept at least 1 record into an empty buffer so oversized tuples never spin on empty flushes.
      if (!current_run.empty() && current_bytes + entry_bytes > budget) {
        flush_initial_run();
      }
      current_bytes += entry_bytes;
      current_run.push_back(std::move(entry));
    }

    // Fast path: everything fit in memory; never touch the filesystem.
    if (!active_file_.IsOpen()) {
      std::sort(current_run.begin(), current_run.end(), cmp_);
      in_memory_tuples_.reserve(current_run.size());
      for (auto &entry : current_run) {
        in_memory_tuples_.push_back(std::move(entry.second));
      }
      return;
    }

    // Spill path: flush final run and finish Pass 0.
    flush_initial_run();
    initial_writer->Flush();
    initial_writer.reset();

    // Multi-pass bounded K-way merge with 2-FD ping-pong when runs exceed max_fan_in.
    // Reserve min_run_buf for the output write buffer; enforce fan-in >= 2 even under tiny budgets (e.g. 4 KiB).
    const size_t read_budget_mp = budget > min_run_buf ? (budget - min_run_buf) : min_run_buf;
    const size_t max_fan_in = std::max<size_t>(2, read_budget_mp / min_run_buf);
    const HeapCompare heap_cmp{&cmp_};

    while (runs_.size() > max_fan_in) {
      ++merge_pass_count_;
      TempSortFile next_file = TempSortFile::Create(options.temp_dir_);
      BufferedRunWriter pass_writer(&next_file, min_run_buf, &active_spill_bytes_, max_spill_bytes, &peak_spill_bytes_);
      std::vector<RunRange> next_runs;

      for (size_t group_start = 0; group_start < runs_.size(); group_start += max_fan_in) {
        const size_t group_end = std::min(runs_.size(), group_start + max_fan_in);
        const size_t fan_in = group_end - group_start;
        const size_t per_run_buf = std::max<size_t>(min_run_buf, read_budget_mp / fan_in);

        std::vector<RunReader> pass_readers;
        pass_readers.reserve(fan_in);
        std::vector<HeapItem> pass_heap;
        pass_heap.reserve(fan_in);

        for (size_t i = 0; i < fan_in; ++i) {
          pass_readers.emplace_back(&active_file_, runs_[group_start + i], per_run_buf);
          Tuple t;
          if (pass_readers.back().NextTuple(&t)) {
            SortKey key = GenerateSortKey(t, order_bys, schema);
            pass_heap.push_back({{std::move(key), std::move(t)}, i});
          }
        }
        std::make_heap(pass_heap.begin(), pass_heap.end(), heap_cmp);

        const uint64_t out_start = pass_writer.CurrentOffset();
        while (!pass_heap.empty()) {
          std::pop_heap(pass_heap.begin(), pass_heap.end(), heap_cmp);
          HeapItem top = std::move(pass_heap.back());
          pass_heap.pop_back();
          pass_writer.AppendTuple(top.entry_.second);

          Tuple next_t;
          if (pass_readers[top.run_idx_].NextTuple(&next_t)) {
            SortKey next_key = GenerateSortKey(next_t, order_bys, schema);
            pass_heap.push_back({{std::move(next_key), std::move(next_t)}, top.run_idx_});
            std::push_heap(pass_heap.begin(), pass_heap.end(), heap_cmp);
          }
        }
        const uint64_t out_end = pass_writer.CurrentOffset();
        next_runs.push_back({out_start, out_end - out_start});
      }

      pass_writer.Flush();
      // Immediately close the previous unlinked FD so the kernel reclaims its disk blocks.
      const uint64_t old_bytes = active_file_.Size();
      active_file_.Close();
      active_spill_bytes_ = active_spill_bytes_ >= old_bytes ? (active_spill_bytes_ - old_bytes) : 0;
      active_file_ = std::move(next_file);
      runs_ = std::move(next_runs);
    }

    // Prepare final streaming K-way merge state for Next().
    const size_t final_fan_in = runs_.size();
    const size_t per_run_buf = std::max<size_t>(min_run_buf, budget / std::max<size_t>(1, final_fan_in));
    readers_.reserve(final_fan_in);
    merge_heap_.reserve(final_fan_in);
    for (size_t i = 0; i < final_fan_in; ++i) {
      readers_.emplace_back(&active_file_, runs_[i], per_run_buf);
      Tuple t;
      if (readers_.back().NextTuple(&t)) {
        SortKey key = GenerateSortKey(t, order_bys, schema);
        merge_heap_.push_back({{std::move(key), std::move(t)}, i});
      }
    }
    std::make_heap(merge_heap_.begin(), merge_heap_.end(), heap_cmp);
  } catch (...) {
    ResetState();
    throw;
  }
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::Next(Tuple *tuple, RID *rid) -> bool {
  if (!in_memory_tuples_.empty()) {
    if (in_memory_idx_ >= in_memory_tuples_.size()) {
      in_memory_tuples_.clear();
      in_memory_idx_ = 0;
      return false;
    }
    *tuple = std::move(in_memory_tuples_[in_memory_idx_++]);
    *rid = tuple->GetRid();
    return true;
  }

  if (merge_heap_.empty()) {
    ResetState();
    return false;
  }

  const HeapCompare heap_cmp{&cmp_};
  std::pop_heap(merge_heap_.begin(), merge_heap_.end(), heap_cmp);
  HeapItem top = std::move(merge_heap_.back());
  merge_heap_.pop_back();

  Tuple next_t;
  if (readers_[top.run_idx_].NextTuple(&next_t)) {
    const Schema &schema = child_executor_->GetOutputSchema();
    SortKey next_key = GenerateSortKey(next_t, plan_->GetOrderBy(), schema);
    merge_heap_.push_back({{std::move(next_key), std::move(next_t)}, top.run_idx_});
    std::push_heap(merge_heap_.begin(), merge_heap_.end(), heap_cmp);
  }

  *tuple = std::move(top.entry_.second);
  *rid = tuple->GetRid();
  if (merge_heap_.empty()) {
    ResetState();
  }
  return true;
}

template class ExternalMergeSortExecutor<2>;

}  // namespace bustub
