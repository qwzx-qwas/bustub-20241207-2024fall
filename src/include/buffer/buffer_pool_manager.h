// ===----------------------------------------------------------------------===//
//
//                         BusTub
//
// buffer_pool_manager.h
//
// Identification: src/include/buffer/buffer_pool_manager.h
//
// Copyright (c) 2015-2024, Carnegie Mellon University Database Group
//
// ===----------------------------------------------------------------------===//

//===----------------------------------------------------------------------===//
// Array-resident page cache. No lock spans backend IO or content waits.
//===----------------------------------------------------------------------===//
#pragma once
#include <cstddef>
#include <memory>
#include <optional>
#include "buffer/access_type.h"
#include "buffer/translation_directory.h"
#include "buffer/page_storage.h"
#include "common/config.h"
#include "storage/disk/disk_manager.h"
#include "storage/disk/resource_budget.h"
#include "storage/page/page_guard.h"
namespace bustub {
class ResourceBudget;
class DiskManager;
class LogManager;
struct BufferPoolState;
struct ShortReader;
/** Thread-affine, bounded CPU-only reads. Callback must not retain body pointers,
 * block, perform IO, or mutate storage. The owning manager outlives this scope. */
class IndexShortRead {
 public:
  explicit IndexShortRead(BufferPoolState &state);
  ~IndexShortRead();
  IndexShortRead(const IndexShortRead &) = delete;
  auto operator=(const IndexShortRead &) -> IndexShortRead & = delete;
  template <class Function>
  auto Read(page_id_t page, Function &&consume) -> bool {
    const auto *body = Acquire(page);
    if (!body) return false;
    try { consume(body); } catch (...) { Release(); throw; }
    Release();
    return true;
  }
 private:
  auto Acquire(page_id_t page) -> const char *;
  void Release();
  BufferPoolState &state_;
  ShortReader *reader_{nullptr};
  std::optional<TranslationContext> directory_scope_;
};
struct BufferPoolOptions {
  size_t directory_bytes_;
  size_t arena_bytes_;
  size_t max_inflight_pages_;
  bool advise_huge_pages_;
  size_t prefetch_pages_;  // Explicit quota/window; zero disables speculative IO.
  std::shared_ptr<ResourceBudget> memory_budget_{};
};
struct CapturedPage {
  page_id_t page_;
  std::array<char, BUSTUB_PAGE_SIZE> bytes_;
};
struct PageCapture {
  ResourceCharge memory_;  // Follows the immutable copied pages, independently of the cache.
  uint64_t next_page_;
  std::vector<CapturedPage> dirty_;
};
class BufferPoolManager {
 public:
  using ReadGuard = ReadPageGuard;
  using WriteGuard = WritePageGuard;
  BufferPoolManager(size_t num_frames, DiskManager *disk_manager, LogManager *log_manager = nullptr);
  BufferPoolManager(size_t num_frames, std::shared_ptr<PageStorage> storage, BufferPoolOptions options);
  ~BufferPoolManager();
  auto Size() const -> size_t;
  auto NewPage() -> page_id_t;
  void SetNextPageIdForRecovery(page_id_t next_page_id);
  auto DeletePage(page_id_t page_id) -> bool;
  auto SupportsPageRetirement() const -> bool;
  /** Caller has removed record/index/undo references. False means another pin
   * or IO still owns the page. On success consumes victim and publishes the
   * durable replacement image into link. Failure fences this cache until reopen. */
  auto RetirePage(ReadPageGuard &victim, WritePageGuard &link, const std::array<char, BUSTUB_PAGE_SIZE> &replacement)
      -> bool;
  void ReclaimRetiredPages();
  auto CheckedWritePage(page_id_t page_id, AccessType access_type = AccessType::Unknown)
      -> std::optional<WritePageGuard>;
  auto CheckedReadPage(page_id_t page_id, AccessType access_type = AccessType::Unknown) -> std::optional<ReadPageGuard>;
  auto WritePage(page_id_t page_id, AccessType access_type = AccessType::Unknown) -> WritePageGuard;
  auto ReadPage(page_id_t page_id, AccessType access_type = AccessType::Unknown) -> ReadPageGuard;
  // Only A index consumers opt in; MetadataPager has no such capability.
  auto ReadIndexPage(page_id_t page) -> ReadPageGuard;
  auto WriteIndexPage(page_id_t page) -> WritePageGuard;
  auto ShortRead() -> IndexShortRead;
  auto FlushPage(page_id_t page_id) -> bool;
  void FlushAllPages();
  /** Bounded background preflush; does not evict hot pages. */
  void FlushDirtyPages(size_t max_pages, const std::atomic<bool> *cancelled = nullptr);
  /** Owner excludes business mutation/retirement while capturing its boundary.
   * Copies only selected dirty resident pages, never waits for device IO. */
  auto CapturePages(const std::vector<page_id_t> &pages, size_t max_bytes) -> PageCapture;
  /** Bounded hints from an existing query RID window. Never waits for device IO. */
  void PrefetchPages(const std::vector<page_id_t> &pages);
  auto PrefetchWindow() const -> size_t;
  auto GetPinCount(page_id_t page_id) -> std::optional<size_t>;
  /** Stop new calls and drain accepted work. Existing guards retain the old
   * arena; no automatic flush/checkpoint. Owner must not destroy during a call. */
  void Close();

 private:
  std::shared_ptr<BufferPoolState> state_;
};
}  // namespace bustub
