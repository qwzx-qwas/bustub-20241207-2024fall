#include "storage/disk/metadata_engine.h"
#include "storage/disk/storage_error_policy.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>  // NOLINT(build/c++11)
#include <set>
#include <tuple>
#include <utility>
#include "buffer/clock_pro_replacer.h"

#include "common/byte_codec.h"
#include "common/rid.h"
#include "storage/disk/metadata_backend.h"
#include "storage/index/b_plus_tree.h"

namespace bustub {
namespace {
constexpr size_t TRAILER = 64;
constexpr size_t BODY = BUSTUB_PAGE_SIZE - TRAILER;
constexpr size_t SLOT_BYTES = 16;
constexpr size_t RECORD_HEADER = 8;
constexpr size_t OVERFLOW_HEADER = 8;
constexpr page_id_t HEADER_PAGE = 0;
constexpr uint32_t FORMAT_VERSION = 1;
constexpr char FORMAT_MAGIC[] = "BUSTMETA";
constexpr uint32_t FULL = 1;
constexpr uint32_t PATCH = 2;
constexpr uint32_t CHECKPOINT = 2;

enum class PageKind : uint32_t { Root = 1, Tree = 2, Records = 3, Overflow = 4, Free = 5 };
using TreeKey = GenericKey<32>;
struct KeyCompare {
  auto operator()(const TreeKey &a, const TreeKey &b) const -> int {
    return std::memcmp(a.data_, b.data_, sizeof(a.data_));
  }
};
using Leaf = BPlusTreeLeafPage<TreeKey, RID, KeyCompare>;
using Internal = BPlusTreeInternalPage<TreeKey, page_id_t, KeyCompare>;
static_assert(sizeof(TreeKey) == 32 && sizeof(RID) == 8 && sizeof(page_id_t) == 4);
static_assert(sizeof(BPlusTreePage) == 12 && sizeof(Leaf) <= BUSTUB_PAGE_SIZE && sizeof(Internal) <= BUSTUB_PAGE_SIZE);
// Arrays retain their upstream layout; reserve trailer bytes in the value array.
constexpr int LEAF_LIMIT = (BUSTUB_PAGE_SIZE - 16) / (sizeof(TreeKey) + sizeof(RID)) - TRAILER / sizeof(RID);
constexpr int INTERNAL_LIMIT =
    (BUSTUB_PAGE_SIZE - 12) / (sizeof(TreeKey) + sizeof(page_id_t)) - TRAILER / sizeof(page_id_t);

void Require(bool condition, const char *message) {
  if (!condition) {
    throw MetadataError(MetadataErrorCode::Corrupt, message);
  }
}

// Runtime page fields are native; EncodeBody/DecodeBody are the sole disk codec.
template <class T>
auto Load(const char *data, size_t offset) -> T {
  T value;
  std::memcpy(&value, data + offset, sizeof(T));
  return value;
}
template <class T>
void Store(char *data, size_t offset, T value) {
  std::memcpy(data + offset, &value, sizeof(T));
}
auto EncodeKey(const MetadataKey &key) -> TreeKey {
  ByteWriter w;
  w.PutU64(key.category_);
  w.PutU64(key.owner_);
  w.PutU64(key.item_);
  TreeKey result{};
  std::memcpy(result.data_, w.Data().data(), w.Data().size());
  return result;
}
auto DecodeKey(const TreeKey &key) -> MetadataKey {
  ByteReader r(reinterpret_cast<const std::byte *>(key.data_), 24);
  return {r.ReadU64(), r.ReadU64(), r.ReadU64()};
}

enum class ImageUse { Create, Read, Preserve };

struct PageBudget {
  PageBudget(uint32_t limit, std::shared_ptr<ResourceBudget> memory)
      : limit_(limit), memory_(ResourceAccount::Create(std::move(memory))) {}
  std::atomic<uint32_t> live_{0};
  uint32_t limit_;
  std::shared_ptr<ResourceAccount> memory_;
};
struct PageImage {
  alignas(8) std::array<char, BUSTUB_PAGE_SIZE> data_{};
  PageKind kind_{PageKind::Tree};
  uint64_t generation_{1};
  uint64_t lsn_{0};
  ResourceCharge memory_;
};
struct PageState {
  page_id_t id_;
  PageKind kind_;
  uint64_t generation_, lsn_;
  ResourceCharge memory_;
  // Protected by MetadataCache::mutex_. ReadGuard holds the actual body.
  std::shared_ptr<PageImage> body_;
  frame_id_t frame_{INVALID_FRAME_ID};
  bool reloadable_{false};
};
class MetadataCache {
 public:
  MetadataCache(MetadataBackend &backend, IOExecutor &executor, const MetadataOptions &options);
  class Call {
   public:
    explicit Call(MetadataCache &cache) : cache_(cache) {
      std::lock_guard lock(cache_.mutex_);
      if (cache_.closed_) throw MetadataError(MetadataErrorCode::NotReady, "metadata view is closed");
      ++cache_.calls_;
    }
    ~Call() {
      std::lock_guard lock(cache_.mutex_);
      --cache_.calls_;
      cache_.changed_.notify_all();
    }

   private:
    MetadataCache &cache_;
  };
  struct Slot {
    explicit Slot(ResourceCharge charge) : charge_(std::move(charge)) {}
    ResourceCharge charge_;
    std::mutex io_;  // Serializes loads and overwrite of ONE physical position.
    std::weak_ptr<PageState> disk_;
    std::shared_ptr<PageState> pending_;
    page_id_t prev_{INVALID_PAGE_ID}, next_{INVALID_PAGE_ID};
    bool queued_{false};
  };
  auto Status() -> MetadataCacheStatus {
    std::lock_guard lock(mutex_);
    return {slots_.size(), budget_->live_.load(), loads_, evictions_};
  }
  auto NewImage(ImageUse use = ImageUse::Create) -> std::shared_ptr<PageImage>;
  auto Describe(page_id_t id, std::shared_ptr<PageImage> body) -> std::shared_ptr<PageState>;
  auto Get(const std::shared_ptr<PageState> &page) -> std::shared_ptr<const PageImage>;
  void Ensure(size_t pages);
  void Publish(const std::shared_ptr<PageState> &page);
  auto Pending(size_t limit) -> std::vector<std::shared_ptr<PageState>>;
  auto LockPosition(page_id_t id) -> std::unique_lock<std::mutex>;
  auto Preserve(const std::shared_ptr<PageState> &page) -> std::shared_ptr<const PageImage>;
  void Overwrite(page_id_t id);
  void Durable(const std::shared_ptr<PageState> &page);
  void Close();

 private:
  struct ReclaimMiss {
    uint32_t borrowed_skipped_{0}, nonreloadable_skipped_{0}, tries_{0};
    MetadataReclaimStop stop_{MetadataReclaimStop::None};
  };
  auto Reclaim(ReclaimMiss *miss = nullptr) -> bool;
  auto ReportPressure(ImageUse use, bool byte_budget, const ReclaimMiss &miss) -> MetadataImagePressure;
  void Track(const std::shared_ptr<PageState> &page);
  auto LoadLocked(const std::shared_ptr<PageState> &page, ImageUse use) -> std::shared_ptr<const PageImage>;
  void Unqueue(Slot &slot);
  MetadataBackend &backend_;
  IOExecutor &executor_;
  const uint32_t max_value_;
  std::shared_ptr<PageBudget> budget_;
  ClockProReplacer policy_;
  std::vector<std::weak_ptr<PageState>> frames_;
  std::vector<frame_id_t> skipped_;  // Bounded scratch for one eviction attempt.
  ResourceCharge frames_memory_;
  // Access the vector itself under mutex_; Slot addresses never change.
  std::vector<std::unique_ptr<Slot>> slots_;
  std::mutex mutex_;
  std::condition_variable changed_;
  bool closed_{false};
  std::exception_ptr error_;
  size_t calls_{0}, frame_cursor_{0};
  uint64_t loads_{0}, evictions_{0};
  std::array<uint64_t, 3> pressure_events_{};
  page_id_t head_{INVALID_PAGE_ID}, tail_{INVALID_PAGE_ID};
 public:
  void LatchError(const std::exception_ptr &error) {
    if (!error) return;
    std::lock_guard lock(mutex_);
    if (error_ || IsTransientStorageBusy(error) || IsTransientSpaceError(error) ||
        IsExpectedShutdownError(error, closed_)) {
      return;
    }
    try {
      std::rethrow_exception(error);
    } catch (const MetadataError &e) {
      if (e.Code() == MetadataErrorCode::Conflict || e.Code() == MetadataErrorCode::ResourceUnavailable ||
          (closed_ && e.Code() == MetadataErrorCode::NotReady)) {
        return;
      }
    } catch (...) {
    }
    error_ = error;
  }
  auto RecordedError() -> std::exception_ptr {
    std::lock_guard lock(mutex_);
    return error_;
  }
};
}  // namespace

namespace {
constexpr uint64_t PAYLOAD_NAMESPACE = uint64_t{254} << 56;
constexpr uint32_t PAYLOAD_RECORD = 3;
using PayloadKey = std::tuple<uint64_t, uint64_t, uint64_t>;
auto PayloadIdentity(MetadataKey key) -> PayloadKey { return {key.category_, key.owner_, key.item_}; }
auto PayloadStorageKey(MetadataKey key) -> MetadataKey {
  if (key.category_ >= (uint64_t{1} << 56)) throw std::invalid_argument("payload namespace exceeds 56 bits");
  return {PAYLOAD_NAMESPACE | key.category_, key.owner_, key.item_};
}
}  // namespace
struct MetadataVersion {
  std::vector<std::shared_ptr<PageState>> pages_;
  std::shared_ptr<MetadataCache> cache_;
  std::map<PayloadKey, JournalPayload> payloads_;
  uint64_t payload_bytes_{0};
};

namespace {
// Derived from record pages, never persisted. Only the B writer uses this index;
// snapshots continue to own page versions, not allocation policy. A transaction
// overlays changed pages and transfers prepared nodes only after WAL durability.
struct RecordSpace {
  uint32_t slots_{0}, deleted_{0}, live_bytes_{0};
  auto Capacity() const -> int32_t {
    return static_cast<int32_t>(BODY - RECORD_HEADER) - static_cast<int32_t>(slots_ * SLOT_BYTES + live_bytes_) -
           (deleted_ == 0 ? static_cast<int32_t>(SLOT_BYTES) : 0);
  }
  auto operator==(const RecordSpace &other) const -> bool {
    return slots_ == other.slots_ && deleted_ == other.deleted_ && live_bytes_ == other.live_bytes_;
  }
};
class RecordSpaceIndex {
 public:
  explicit RecordSpaceIndex(std::shared_ptr<ResourceAccount> memory, RecordSpaceIndex *base = nullptr)
      : memory_(std::move(memory)), base_(base) {}
  auto Get(page_id_t id) const -> RecordSpace {
    const auto found = pages_.find(id);
    if (found != pages_.end()) return found->second.space_;
    Require(base_ != nullptr, "record space index is missing a page");
    return base_->Get(id);
  }
  auto Candidate(size_t bytes) const -> page_id_t {
    const auto lower = std::make_pair(static_cast<int32_t>(bytes), page_id_t{0});
    auto own = fit_.lower_bound(lower);
    if (base_ == nullptr) return own == fit_.end() ? INVALID_PAGE_ID : own->second;
    auto old = base_->fit_.lower_bound(lower);
    while (old != base_->fit_.end() && pages_.count(old->second) != 0) ++old;
    if (old == base_->fit_.end()) return own == fit_.end() ? INVALID_PAGE_ID : own->second;
    return own == fit_.end() || *old < *own ? old->second : own->second;
  }
  void Set(page_id_t id, RecordSpace space) {
    auto found = pages_.find(id);
    if (found == pages_.end()) {
      // Account both ordered-tree nodes, including their link/storage overhead.
      constexpr size_t bytes =
          sizeof(std::pair<const page_id_t, Entry>) + sizeof(std::pair<int32_t, page_id_t>) + 8 * sizeof(void *);
      const auto progress = ProgressWork::Active();
      if (!memory_->Reserve(bytes, progress)) throw MetadataCommitBusy("record space index budget held");
      ResourceCharge charge(memory_, bytes, progress);
      found = pages_.emplace(id, Entry{space, std::move(charge)}).first;
    } else {
      fit_.erase({found->second.space_.Capacity(), id});
      found->second.space_ = space;
    }
    fit_.emplace(space.Capacity(), id);
  }
  void Publish() {
    if (base_ == nullptr) return;
    for (const auto &[id, entry] : pages_) {
      auto old = base_->pages_.find(id);
      if (old != base_->pages_.end()) {
        base_->fit_.erase({old->second.space_.Capacity(), id});
        base_->pages_.erase(old);
      }
    }
    // Equal allocators: node transfer does not allocate after Durable.
    base_->pages_.merge(pages_);
    base_->fit_.merge(fit_);
  }
  void Clear() {
    fit_.clear();
    pages_.clear();
  }
  auto Memory() const -> const std::shared_ptr<ResourceAccount> & { return memory_; }

 private:
  struct Entry {
    RecordSpace space_;
    ResourceCharge charge_;
  };
  std::shared_ptr<ResourceAccount> memory_;
  RecordSpaceIndex *base_;
  std::map<page_id_t, Entry> pages_;
  std::set<std::pair<int32_t, page_id_t>> fit_;
};

class MetadataPager {
 public:
  class ReadGuard {
   public:
    ReadGuard(page_id_t id, std::shared_ptr<const PageImage> page) : id_(id), page_(std::move(page)) {}
    template <class T>
    auto As() const -> const T * {
      return reinterpret_cast<const T *>(page_->data_.data());
    }
    auto GetPageId() const -> page_id_t { return id_; }

   private:
    page_id_t id_{INVALID_PAGE_ID};
    std::shared_ptr<const PageImage> page_;
  };
  class WriteGuard {
   public:
    WriteGuard() = default;
    WriteGuard(page_id_t id, std::shared_ptr<PageImage> page) : id_(id), page_(std::move(page)) {}
    template <class T>
    auto As() const -> const T * {
      return reinterpret_cast<const T *>(page_->data_.data());
    }
    template <class T>
    auto AsMut() -> T * {
      return reinterpret_cast<T *>(page_->data_.data());
    }
    auto GetPageId() const -> page_id_t { return id_; }
    void Drop() { page_.reset(); }

   private:
    page_id_t id_{INVALID_PAGE_ID};
    std::shared_ptr<PageImage> page_;
  };

  explicit MetadataPager(const MetadataVersion &view) : view_(view), call_(*view.cache_) {}
  MetadataPager(MetadataVersion &working, uint32_t limit, RecordSpaceIndex *spaces = nullptr)
      : view_(working), call_(*working.cache_), working_(&working), limit_(limit), spaces_(spaces) {}

  auto Image(page_id_t id) const -> std::shared_ptr<const PageImage> {
    Require(id >= 0 && static_cast<size_t>(id) < view_.pages_.size() && view_.pages_[id] != nullptr,
            "metadata page reference is invalid");
    return view_.cache_->Get(view_.pages_[id]);
  }
  auto ReadPage(page_id_t id) const -> ReadGuard {
    auto body = Image(id);
    Require(body->kind_ != PageKind::Free, "metadata read references a free page");
    return {id, std::move(body)};
  }
  auto Mutable(page_id_t id) -> std::shared_ptr<PageImage> {
    if (working_ == nullptr) {
      throw std::logic_error("cannot modify a metadata snapshot");
    }
    const auto old = Image(id);
    if (!dirty_[id]) {
      auto copy = view_.cache_->NewImage();
      copy->data_ = old->data_;
      copy->kind_ = old->kind_;
      copy->generation_ = old->generation_;
      copy->lsn_ = old->lsn_;
      dirty_[id] = copy;
      working_->pages_[id] = view_.cache_->Describe(id, copy);
    }
    return dirty_[id];
  }
  auto WritePage(page_id_t id) -> WriteGuard { return {id, Mutable(id)}; }
  auto NewPage() -> page_id_t { return Allocate(PageKind::Tree); }
  auto Allocate(PageKind kind) -> page_id_t {
    auto header = Mutable(HEADER_PAGE);
    auto free = Load<page_id_t>(header->data_.data(), 8);
    auto image = view_.cache_->NewImage();
    image->kind_ = kind;
    page_id_t id;
    if (free != INVALID_PAGE_ID) {
      const auto previous = Image(free);
      Require(previous->kind_ == PageKind::Free, "invalid metadata free list");
      Require(previous->generation_ != std::numeric_limits<uint64_t>::max(), "metadata generation exhausted");
      image->generation_ = previous->generation_ + 1;
      Store(header->data_.data(), 8, Load<page_id_t>(previous->data_.data(), 0));
      id = free;
      working_->pages_[id] = view_.cache_->Describe(id, image);
      dirty_[id] = image;
    } else {
      if (working_->pages_.size() >= limit_) {
        throw MetadataError(MetadataErrorCode::ResourceUnavailable, "metadata page region is full", true);
      }
      id = static_cast<page_id_t>(working_->pages_.size());
      working_->pages_.push_back(view_.cache_->Describe(id, image));
      dirty_[id] = image;
      Store(header->data_.data(), 4, static_cast<uint32_t>(working_->pages_.size()));
    }
    return id;
  }
  auto DeletePage(page_id_t id) -> bool {
    Require(id != HEADER_PAGE && Image(id)->kind_ != PageKind::Free, "invalid metadata page release");
    auto header = Mutable(HEADER_PAGE);
    auto image = Mutable(id);
    image->data_.fill(0);
    image->kind_ = PageKind::Free;
    Store(image->data_.data(), 0, Load<page_id_t>(header->data_.data(), 8));
    Store(header->data_.data(), 8, id);
    return true;
  }
  auto Spaces() -> RecordSpaceIndex & { return *spaces_; }
  void PublishSpaces() {
    if (spaces_) spaces_->Publish();
  }
  auto Dirty() const -> const std::map<page_id_t, std::shared_ptr<PageImage>> & { return dirty_; }

 private:
  const MetadataVersion &view_;
  MetadataCache::Call call_;
  MetadataVersion *working_{nullptr};
  uint32_t limit_{0};
  RecordSpaceIndex *spaces_{nullptr};
  std::map<page_id_t, std::shared_ptr<PageImage>> dirty_;
};
using Tree = BPlusTree<TreeKey, RID, KeyCompare, MetadataPager>;

auto TreeFor(MetadataPager *pager) -> Tree {
  return Tree("metadata", HEADER_PAGE, pager, KeyCompare{}, LEAF_LIMIT, INTERNAL_LIMIT, BPlusTreeOpenMode::Open);
}

// Slotted record pages store small values together; larger values use a page
// chain. Slots are stable within one published version, and tombstones reusable.
struct Slot {
  uint32_t offset_;
  uint32_t size_;
  page_id_t overflow_;
  uint32_t total_;
};
auto ReadSlot(const char *data, uint32_t slot) -> Slot {
  const size_t p = RECORD_HEADER + SLOT_BYTES * slot;
  return {Load<uint32_t>(data, p), Load<uint32_t>(data, p + 4), Load<page_id_t>(data, p + 8),
          Load<uint32_t>(data, p + 12)};
}
void WriteSlot(char *data, uint32_t slot, const Slot &value) {
  const size_t p = RECORD_HEADER + SLOT_BYTES * slot;
  Store(data, p, value.offset_);
  Store(data, p + 4, value.size_);
  Store(data, p + 8, value.overflow_);
  Store(data, p + 12, value.total_);
}
constexpr uint32_t DELETED = std::numeric_limits<uint32_t>::max();

auto ReadValue(const MetadataPager &pager, RID rid) -> std::vector<std::byte> {
  const auto image = pager.Image(rid.GetPageId());
  Require(image->kind_ == PageKind::Records, "metadata value references a non-record page");
  const auto *data = image->data_.data();
  Require(rid.GetSlotNum() < Load<uint32_t>(data, 4), "metadata value slot is invalid");
  auto slot = ReadSlot(data, rid.GetSlotNum());
  Require(slot.total_ != DELETED, "metadata index references a deleted value");
  if (slot.overflow_ == INVALID_PAGE_ID) {
    Require(slot.offset_ <= BODY && slot.size_ <= BODY - slot.offset_ && slot.size_ == slot.total_,
            "invalid inline metadata value");
    auto begin = reinterpret_cast<const std::byte *>(data + slot.offset_);
    return {begin, begin + slot.size_};
  }
  std::vector<std::byte> result;
  result.reserve(slot.total_);
  auto next = slot.overflow_;
  while (next != INVALID_PAGE_ID) {
    const auto page = pager.Image(next);
    Require(page->kind_ == PageKind::Overflow, "metadata value references a non-overflow page");
    auto length = Load<uint32_t>(page->data_.data(), 4);
    Require(length > 0 && length <= BODY - OVERFLOW_HEADER && length <= slot.total_ - result.size(),
            "invalid metadata overflow length or cycle");
    auto begin = reinterpret_cast<const std::byte *>(page->data_.data() + OVERFLOW_HEADER);
    result.insert(result.end(), begin, begin + length);
    next = Load<page_id_t>(page->data_.data(), 0);
  }
  Require(result.size() == slot.total_, "incomplete metadata overflow value");
  return result;
}

auto SummarizeRecords(const PageImage &page) -> RecordSpace {
  Require(page.kind_ == PageKind::Records, "record space candidate has wrong page kind");
  RecordSpace space{Load<uint32_t>(page.data_.data(), 4), 0, 0};
  Require(space.slots_ <= (BODY - RECORD_HEADER) / SLOT_BYTES, "invalid metadata slot count");
  for (uint32_t i = 0; i < space.slots_; ++i) {
    const auto slot = ReadSlot(page.data_.data(), i);
    if (slot.total_ == DELETED)
      ++space.deleted_;
    else
      space.live_bytes_ += slot.size_;
  }
  Require(RECORD_HEADER + space.slots_ * SLOT_BYTES + space.live_bytes_ <= BODY, "metadata record space exceeds page");
  return space;
}

auto OverwriteInline(MetadataPager *pager, RID rid, const std::vector<std::byte> &value) -> bool {
  const auto page = pager->Image(rid.GetPageId());
  Require(page->kind_ == PageKind::Records && rid.GetSlotNum() < Load<uint32_t>(page->data_.data(), 4),
          "invalid metadata value slot");
  const auto slot = ReadSlot(page->data_.data(), rid.GetSlotNum());
  Require(slot.total_ != DELETED, "metadata index references a deleted value");
  if (slot.overflow_ != INVALID_PAGE_ID || slot.total_ != value.size()) return false;
  Require(slot.size_ == slot.total_ && slot.offset_ <= BODY && slot.size_ <= BODY - slot.offset_,
          "invalid inline metadata value");
  auto copy = pager->Mutable(rid.GetPageId());
  if (!value.empty()) std::memcpy(copy->data_.data() + slot.offset_, value.data(), value.size());
  return true;
}

void RemoveValue(MetadataPager *pager, RID rid) {
  auto page = pager->Mutable(rid.GetPageId());
  auto slot = ReadSlot(page->data_.data(), rid.GetSlotNum());
  auto space = pager->Spaces().Get(rid.GetPageId());
  space.live_bytes_ -= slot.size_;
  ++space.deleted_;
  auto next = slot.overflow_;
  while (next != INVALID_PAGE_ID) {
    auto after = Load<page_id_t>(pager->Image(next)->data_.data(), 0);
    pager->DeletePage(next);
    next = after;
  }
  WriteSlot(page->data_.data(), rid.GetSlotNum(), {0, 0, INVALID_PAGE_ID, DELETED});
  // Reclaim the directory tail without renumbering any live RID. Otherwise an
  // empty page formerly holding many small values cannot hold one large value.
  auto count = Load<uint32_t>(page->data_.data(), 4);
  while (count > 0 && ReadSlot(page->data_.data(), count - 1).total_ == DELETED) {
    --count;
    --space.deleted_;
  }
  Store(page->data_.data(), 4, count);
  space.slots_ = count;
  pager->Spaces().Set(rid.GetPageId(), space);
}

auto InsertValue(MetadataPager *pager, const std::vector<std::byte> &value) -> RID {
  // A value that cannot fit in an otherwise empty record page gets overflow.
  const size_t inline_bytes = value.size() <= BODY - RECORD_HEADER - SLOT_BYTES ? value.size() : 0;
  auto record = pager->Spaces().Candidate(inline_bytes);
  uint32_t chosen = 0;
  RecordSpace space;
  if (record == INVALID_PAGE_ID) {
    record = pager->Allocate(PageKind::Records);
    auto header = pager->Mutable(HEADER_PAGE);
    auto page = pager->Mutable(record);
    Store(page->data_.data(), 0, Load<page_id_t>(header->data_.data(), 12));
    Store(header->data_.data(), 12, record);
  } else {
    const auto holder = pager->Image(record);
    space = pager->Spaces().Get(record);
    Require(SummarizeRecords(*holder) == space && space.Capacity() >= static_cast<int32_t>(inline_bytes),
            "record space index disagrees with candidate page");
    chosen = space.slots_;
    for (uint32_t i = 0; i < space.slots_; ++i) {
      if (ReadSlot(holder->data_.data(), i).total_ == DELETED) chosen = i;
    }
  }
  auto page = pager->Mutable(record);
  auto previous = page->data_;
  auto count = Load<uint32_t>(previous.data(), 4);
  page->data_.fill(0);
  Store(page->data_.data(), 0, Load<page_id_t>(previous.data(), 0));
  Store(page->data_.data(), 4, count + (chosen == count ? 1U : 0U));
  size_t end = BODY;
  for (uint32_t i = 0; i < count; i++) {
    auto slot = ReadSlot(previous.data(), i);
    if (slot.total_ != DELETED) {
      end -= slot.size_;
      std::memcpy(page->data_.data() + end, previous.data() + slot.offset_, slot.size_);
      slot.offset_ = static_cast<uint32_t>(end);
    }
    WriteSlot(page->data_.data(), i, slot);
  }
  page_id_t overflow = INVALID_PAGE_ID;
  if (inline_bytes == value.size()) {
    end -= inline_bytes;
    if (!value.empty()) {
      std::memcpy(page->data_.data() + end, value.data(), value.size());
    }
  } else {
    size_t remaining = value.size();
    while (remaining > 0) {
      auto length = std::min(remaining, BODY - OVERFLOW_HEADER);
      auto id = pager->Allocate(PageKind::Overflow);
      auto part = pager->Mutable(id);
      Store(part->data_.data(), 0, overflow);
      Store(part->data_.data(), 4, static_cast<uint32_t>(length));
      std::memcpy(part->data_.data() + OVERFLOW_HEADER, value.data() + remaining - length, length);
      remaining -= length;
      overflow = id;
    }
  }
  WriteSlot(
      page->data_.data(), chosen,
      {static_cast<uint32_t>(end), static_cast<uint32_t>(inline_bytes), overflow, static_cast<uint32_t>(value.size())});
  if (chosen == space.slots_)
    ++space.slots_;
  else
    --space.deleted_;
  space.live_bytes_ += inline_bytes;
  pager->Spaces().Set(record, space);
  return {record, chosen};
}

using PageBody = std::array<std::byte, BODY>;
void Put32(PageBody *body, size_t offset, uint32_t value) {
  for (size_t i = 0; i < 4; i++) {
    (*body)[offset + i] = static_cast<std::byte>((value >> ((3 - i) * 8)) & 0xffU);
  }
}
auto Get32(const PageBody &body, size_t offset) -> uint32_t {
  ByteReader r(body.data() + offset, 4);
  return r.ReadU32();
}

auto EncodeBody(const PageImage &image) -> PageBody {
  PageBody body{};
  const auto *data = image.data_.data();
  auto field = [&](size_t offset) { Put32(&body, offset, Load<uint32_t>(data, offset)); };
  switch (image.kind_) {
    case PageKind::Root:
      for (size_t p = 0; p < 16; p += 4) {
        field(p);
      }
      break;
    case PageKind::Tree: {
      const auto *base = reinterpret_cast<const BPlusTreePage *>(data);
      field(0);
      field(4);
      field(8);
      if (base->IsLeafPage()) {
        const auto *leaf = reinterpret_cast<const Leaf *>(data);
        field(12);
        constexpr size_t values = 16 + ((BUSTUB_PAGE_SIZE - 16) / 40) * 32;
        for (int i = 0; i < leaf->GetSize(); i++) {
          auto key = leaf->KeyAt(i);
          auto value = leaf->ValueAt(i);
          std::memcpy(body.data() + 16 + i * 32, key.data_, 32);
          Put32(&body, values + i * 8, static_cast<uint32_t>(value.GetPageId()));
          Put32(&body, values + i * 8 + 4, value.GetSlotNum());
        }
      } else {
        const auto *node = reinterpret_cast<const Internal *>(data);
        constexpr size_t values = 12 + ((BUSTUB_PAGE_SIZE - 12) / 36) * 32;
        for (int i = 0; i < node->GetSize(); i++) {
          if (i != 0) {
            auto key = node->KeyAt(i);
            std::memcpy(body.data() + 12 + i * 32, key.data_, 32);
          }
          Put32(&body, values + i * 4, static_cast<uint32_t>(node->ValueAt(i)));
        }
      }
      break;
    }
    case PageKind::Records: {
      field(0);
      field(4);
      auto count = Load<uint32_t>(data, 4);
      for (uint32_t i = 0; i < count; i++) {
        for (size_t j = 0; j < SLOT_BYTES; j += 4) {
          field(RECORD_HEADER + i * SLOT_BYTES + j);
        }
        auto slot = ReadSlot(data, i);
        if (slot.total_ != DELETED && slot.size_ != 0) {
          std::memcpy(body.data() + slot.offset_, data + slot.offset_, slot.size_);
        }
      }
      break;
    }
    case PageKind::Overflow: {
      field(0);
      field(4);
      auto length = Load<uint32_t>(data, 4);
      std::memcpy(body.data() + OVERFLOW_HEADER, data + OVERFLOW_HEADER, length);
      break;
    }
    case PageKind::Free:
      field(0);
      break;
  }
  return body;
}

void DecodeBody(const PageBody &body, uint32_t max_value, PageImage *image) {
  KeyCompare compare;
  auto *data = image->data_.data();
  image->data_.fill(0);
  auto field = [&](size_t p) { Store(data, p, Get32(body, p)); };
  switch (image->kind_) {
    case PageKind::Root:
      for (size_t p = 0; p < 16; p += 4) {
        field(p);
      }
      break;
    case PageKind::Tree: {
      auto type = Get32(body, 0);
      auto count = Get32(body, 4);
      Require(type == 1 || type == 2, "invalid metadata tree page type");
      auto capacity = type == 1 ? LEAF_LIMIT : INTERNAL_LIMIT;
      Require(
          count > 0 && count <= static_cast<uint32_t>(capacity) && Get32(body, 8) == static_cast<uint32_t>(capacity),
          "invalid metadata tree size");
      field(0);
      field(4);
      field(8);
      if (type == 1) {
        field(12);
        auto *leaf = reinterpret_cast<Leaf *>(data);
        constexpr size_t values = 16 + ((BUSTUB_PAGE_SIZE - 16) / 40) * 32;
        for (uint32_t i = 0; i < count; i++) {
          TreeKey key{};
          std::memcpy(key.data_, body.data() + 16 + i * 32, 32);
          Require(std::all_of(key.data_ + 24, key.data_ + 32, [](char c) { return c == 0; }),
                  "metadata key reserved bytes are nonzero");
          leaf->SetKeyAt(i, key);
          leaf->SetValueAt(i,
                           RID(static_cast<page_id_t>(Get32(body, values + i * 8)), Get32(body, values + i * 8 + 4)));
          Require(i == 0 || compare(leaf->KeyAt(i - 1), key) < 0, "unsorted metadata leaf");
        }
      } else {
        Require(count >= 2, "metadata internal page has no branching");
        auto *node = reinterpret_cast<Internal *>(data);
        constexpr size_t values = 12 + ((BUSTUB_PAGE_SIZE - 12) / 36) * 32;
        for (uint32_t i = 0; i < count; i++) {
          if (i != 0) {
            TreeKey key{};
            std::memcpy(key.data_, body.data() + 12 + i * 32, 32);
            Require(std::all_of(key.data_ + 24, key.data_ + 32, [](char c) { return c == 0; }),
                    "metadata key reserved bytes are nonzero");
            node->SetKeyAt(i, key);
            Require(i == 1 || compare(node->KeyAt(i - 1), key) < 0, "unsorted metadata separators");
          }
          node->SetValueAt(i, static_cast<page_id_t>(Get32(body, values + i * 4)));
        }
      }
      break;
    }
    case PageKind::Records: {
      auto count = Get32(body, 4);
      Require(count <= (BODY - RECORD_HEADER) / SLOT_BYTES, "invalid metadata slot count");
      field(0);
      field(4);
      for (uint32_t i = 0; i < count; i++) {
        for (size_t j = 0; j < SLOT_BYTES; j += 4) {
          field(RECORD_HEADER + i * SLOT_BYTES + j);
        }
        auto slot = ReadSlot(data, i);
        if (slot.total_ == DELETED) {
          Require(slot.size_ == 0 && slot.overflow_ == INVALID_PAGE_ID, "invalid deleted metadata slot");
          continue;
        }
        Require(slot.total_ <= max_value && slot.offset_ >= RECORD_HEADER + count * SLOT_BYTES &&
                    slot.offset_ <= BODY && slot.size_ <= BODY - slot.offset_,
                "invalid metadata slot range");
        Require(slot.overflow_ == INVALID_PAGE_ID ? slot.size_ == slot.total_ : slot.size_ == 0,
                "invalid metadata value location");
        std::memcpy(data + slot.offset_, body.data() + slot.offset_, slot.size_);
      }
      break;
    }
    case PageKind::Overflow: {
      auto length = Get32(body, 4);
      Require(length > 0 && length <= BODY - OVERFLOW_HEADER, "invalid metadata overflow size");
      field(0);
      field(4);
      std::memcpy(data + OVERFLOW_HEADER, body.data() + OVERFLOW_HEADER, length);
      break;
    }
    case PageKind::Free:
      field(0);
      break;
    default:
      throw MetadataError(MetadataErrorCode::Corrupt, "unknown metadata page kind");
  }
}

void Seal(PageImage *page, page_id_t id, uint64_t lsn, const PageBody &body) {
  page->lsn_ = lsn;
  std::array<std::byte, TRAILER> trailer{};
  std::memcpy(trailer.data(), FORMAT_MAGIC, 8);
  auto put = [&](size_t offset, uint64_t value, size_t bytes) {
    for (size_t i = 0; i < bytes; i++) {
      trailer[offset + i] = static_cast<std::byte>((value >> ((bytes - i - 1) * 8)) & 0xffU);
    }
  };
  put(8, FORMAT_VERSION, 4);
  put(12, static_cast<uint32_t>(page->kind_), 4);
  put(16, static_cast<uint32_t>(id), 4);
  put(20, BUSTUB_PAGE_SIZE, 4);
  put(24, page->generation_, 8);
  put(32, lsn, 8);
  auto crc = Crc32c(body.data(), body.size());
  put(40, Crc32cExtend(crc, trailer.data(), 40), 4);
  std::memcpy(page->data_.data() + BODY, trailer.data(), trailer.size());
}

void CheckMetadataAdmission(IOAdmission admission) {
  if (admission != IOAdmission::Accepted) {
    throw MetadataError(
        admission == IOAdmission::Full ? MetadataErrorCode::ResourceUnavailable : MetadataErrorCode::NotReady,
        "metadata page IO was not admitted");
  }
}

void CheckMetadataJournalAdmission(JournalAdmission admission) {
  if (admission == JournalAdmission::Accepted) return;
  if (admission == JournalAdmission::Full) throw MetadataCommitBusy("metadata Journal capacity is held");
  const bool no_space = admission == JournalAdmission::NoSpace;
  throw MetadataError(no_space ? MetadataErrorCode::ResourceUnavailable : MetadataErrorCode::NotReady,
                      "metadata Journal did not admit this batch", no_space);
}

// F02 Full covers both fixed capacity and current contention. Check the former
// before admission so automatic maintenance never retries an impossible batch
// or treats temporarily held IO credits as a device failure.
auto PrepareMetadataPages(MetadataBackend &backend, IOExecutor &executor,
                          const std::vector<MetadataPageRequest> &requests, bool durable) -> IOPreparation {
  IOReadBudget budget;
  const auto bytes_per_page = static_cast<size_t>(BUSTUB_PAGE_SIZE) + executor.DeviceInfo().memory_alignment_ - 1;
  for (size_t i = 0; i < requests.size(); ++i) {
    if (!executor.AccumulateReadBudget(&budget, 1, bytes_per_page))
      throw MetadataError(MetadataErrorCode::ResourceUnavailable, "metadata page batch exceeds IO capacity");
  }
  auto prepared = backend.TryPrepare(requests, durable);
  if (prepared.admission_ == IOAdmission::Full) throw MetadataCommitBusy("metadata page IO credits held");
  CheckMetadataAdmission(prepared.admission_);
  return prepared;
}

struct DiskPageStamp {
  PageKind kind_;
  uint64_t generation_, lsn_;
};
auto CheckDiskPage(const std::byte *bytes, uint32_t id, uint64_t covered) -> DiskPageStamp {
  ByteReader trailer(bytes + BODY, TRAILER);
  const auto magic = trailer.ReadBytes(8);
  Require(std::memcmp(magic.data(), FORMAT_MAGIC, 8) == 0 && trailer.ReadU32() == FORMAT_VERSION,
          "metadata page format mismatch");
  const auto kind = static_cast<PageKind>(trailer.ReadU32());
  Require(trailer.ReadU32() == id && trailer.ReadU32() == BUSTUB_PAGE_SIZE, "metadata page identity mismatch");
  const auto generation = trailer.ReadU64();
  const auto lsn = trailer.ReadU64();
  Require(generation > 0 && lsn > 0 && lsn <= covered &&
              trailer.ReadU32() == Crc32cExtend(Crc32c(bytes, BODY), bytes + BODY, 40),
          ("metadata page checksum/version mismatch: page=" + std::to_string(id)).c_str());
  const auto reserved = trailer.ReadBytes(trailer.Remaining());
  Require(std::all_of(reserved.begin(), reserved.end(), [](std::byte b) { return b == std::byte{0}; }),
          "unsupported metadata page trailer");
  return {kind, generation, lsn};
}

MetadataCache::MetadataCache(MetadataBackend &backend, IOExecutor &executor, const MetadataOptions &options)
    : backend_(backend),
      executor_(executor),
      max_value_(options.max_value_bytes_),
      budget_(std::make_shared<PageBudget>(options.max_live_pages_, options.memory_budget_)),
      policy_(options.max_live_pages_, options.memory_budget_) {
  auto bytes = options.max_live_pages_ * (sizeof(std::weak_ptr<PageState>) + sizeof(frame_id_t));
  if (!budget_->memory_->Reserve(bytes, false)) throw MetadataCommitBusy("metadata directory budget held");
  frames_memory_ = ResourceCharge(budget_->memory_, bytes, false);
  frames_.resize(options.max_live_pages_);
  skipped_.reserve(options.max_live_pages_);
}
auto MetadataCache::Reclaim(ReclaimMiss *miss) -> bool {
  std::lock_guard lock(mutex_);
  if (miss) *miss = {};
  // A candidate with a held body is temporarily ineligible for THIS search.
  // Otherwise the cold hand can keep returning it and starve eligible hot pages.
  auto finish = [&](bool freed) {
    for (const auto frame : skipped_) policy_.SetEvictable(frame, true);
    skipped_.clear();
    return freed;
  };
  for (size_t tries = 0; tries < frames_.size(); ++tries) {
    const auto frame = policy_.Candidate();
    if (!frame) {
      if (miss) miss->stop_ = MetadataReclaimStop::NoCandidate;
      return finish(false);
    }
    if (miss) ++miss->tries_;
    auto page = frames_[*frame].lock();
    if (!page) {
      policy_.Remove(*frame);
      frames_[*frame].reset();
      continue;
    }
    if (!page->reloadable_) {
      if (miss) ++miss->nonreloadable_skipped_;
      policy_.SetEvictable(*frame, false);
      continue;
    }
    if (page->body_.use_count() != 1) {
      if (miss) ++miss->borrowed_skipped_;
      policy_.SetEvictable(*frame, false);
      skipped_.push_back(*frame);
      continue;
    }
    policy_.Evicted(*frame);
    frames_[*frame].reset();
    page->frame_ = INVALID_FRAME_ID;
    page->body_.reset();
    ++evictions_;
    return finish(true);
  }
  if (miss) miss->stop_ = MetadataReclaimStop::ScanLimit;
  return finish(false);
}
auto MetadataCache::ReportPressure(ImageUse use, bool byte_budget, const ReclaimMiss &miss) -> MetadataImagePressure {
  MetadataImagePressure result;
  result.origin_ = use == ImageUse::Preserve ? MetadataImageOrigin::PreserveOld
                   : (use == ImageUse::Read ? MetadataImageOrigin::ColdRead : MetadataImageOrigin::Create);
  result.byte_budget_ = byte_budget;
  result.reclaim_borrowed_skipped_ = miss.borrowed_skipped_;
  result.reclaim_nonreloadable_skipped_ = miss.nonreloadable_skipped_;
  result.reclaim_tries_ = miss.tries_;
  result.reclaim_stop_ = miss.stop_;
  uint64_t uncommitted_lsn0 = 0;
  uint64_t overwritten_old = 0;
  uint64_t min_old_lsn = std::numeric_limits<uint64_t>::max();
  uint64_t max_old_lsn = 0;
  {
    std::lock_guard lock(mutex_);
    result.event_ = ++pressure_events_[static_cast<size_t>(use)];
    result.live_ = budget_->live_.load();
    result.limit_ = budget_->limit_;
    result.ownership_sampled_ = (result.event_ & (result.event_ - 1)) == 0;
    // Keep powers-of-two post-hoc frame scans. Reclaim() miss counters above
    // are captured directly from the failed eviction pass on every refusal.
    if (result.ownership_sampled_) {
      for (const auto &frame : frames_) {
        auto page = frame.lock();
        if (!page || !page->body_) continue;
        if (page->reloadable_) {
          if (page->body_.use_count() == 1) ++result.sole_reloadable_;
          else ++result.shared_reloadable_;
        } else if (slots_[page->id_]->pending_ == page) {
          ++result.pending_;
        } else {
          ++result.other_nonreloadable_;
          if (page->lsn_ == 0) {
            ++uncommitted_lsn0;
          } else {
            ++overwritten_old;
            min_old_lsn = std::min(min_old_lsn, page->lsn_);
            max_old_lsn = std::max(max_old_lsn, page->lsn_);
          }
        }
      }
    }
  }
  // Preserve the existing sampled pressure log. It is not a fatal record.
  if (result.ownership_sampled_) {
    const char *origin = use == ImageUse::Preserve ? "preserve_old" : (use == ImageUse::Read ? "cold_read" : "create");
    std::fprintf(stderr, "metadata_image_pressure origin=%s admission=%s count=%llu live=%u limit=%u "
                         "pending=%llu other_nonreloadable=%llu (uncommitted_lsn0=%llu overwritten_old=%llu "
                         "old_lsn=[%llu..%llu]) shared_reloadable=%llu sole_reloadable=%llu\n",
                 origin, byte_budget ? "byte_budget" : "page_limit", static_cast<unsigned long long>(result.event_),
                 result.live_, result.limit_, static_cast<unsigned long long>(result.pending_),
                 static_cast<unsigned long long>(result.other_nonreloadable_),
                 static_cast<unsigned long long>(uncommitted_lsn0),
                 static_cast<unsigned long long>(overwritten_old),
                 static_cast<unsigned long long>(overwritten_old == 0 ? 0 : min_old_lsn),
                 static_cast<unsigned long long>(max_old_lsn),
                 static_cast<unsigned long long>(result.shared_reloadable_),
                 static_cast<unsigned long long>(result.sole_reloadable_));
  }
  return result;
}

auto MetadataCache::NewImage(ImageUse use) -> std::shared_ptr<PageImage> {
  for (;;) {
    auto live = budget_->live_.load();
    bool counted = false;
    while (live < budget_->limit_) {
      if (budget_->live_.compare_exchange_weak(live, live + 1)) {
        counted = true;
        break;
      }
    }
    if (counted) {
      const bool progress = ProgressWork::Active();
      std::unique_ptr<PageImage> image;
      try {
        if (budget_->memory_->Reserve(sizeof(PageImage), progress)) {
          ResourceCharge charge(budget_->memory_, sizeof(PageImage), progress);
          image = std::make_unique<PageImage>();
          image->memory_ = std::move(charge);
        }
      } catch (...) {
        budget_->live_.fetch_sub(1);
        throw;
      }
      if (image) {
        auto budget = budget_;
        // shared_ptr invokes its deleter if allocating the control block fails.
        // From this handoff onward, only that deleter owns the live-page charge.
        return {image.release(), [budget](PageImage *p) {
                  delete p;
                  budget->live_.fetch_sub(1);
                }};
      }
      budget_->live_.fetch_sub(1);
    }
    ReclaimMiss miss;
    if (!Reclaim(&miss)) {
      if (!counted && budget_->live_.load() < budget_->limit_) continue;
      const auto pressure = ReportPressure(use, counted, miss);
      throw MetadataCommitBusy("metadata bodies held by dirty versions or readers", pressure);
    }
  }
}
void MetadataCache::Track(const std::shared_ptr<PageState> &page) {
  // mutex_ held. There cannot be more tracked bodies than the live image limit.
  for (size_t n = 0; n < frames_.size(); ++n) {
    const auto f = frame_cursor_;
    frame_cursor_ = (frame_cursor_ + 1) % frames_.size();
    if (!frames_[f].expired()) continue;
    policy_.Remove(static_cast<frame_id_t>(f));
    policy_.Admit(static_cast<frame_id_t>(f), {static_cast<uint64_t>(page->id_), page->generation_, page->lsn_});
    frames_[f] = page;
    page->frame_ = static_cast<frame_id_t>(f);
    policy_.SetEvictable(page->frame_, page->reloadable_);
    return;
  }
  throw std::logic_error("metadata residency exceeds image budget");
}
void MetadataCache::Ensure(size_t pages) {
  std::lock_guard lock(mutex_);
  while (slots_.size() < pages) {
    const bool progress = ProgressWork::Active();
    const auto bytes = sizeof(Slot) + sizeof(std::unique_ptr<Slot>);
    if (!budget_->memory_->Reserve(bytes, progress)) throw MetadataCommitBusy("metadata descriptors budget held");
    ResourceCharge charge(budget_->memory_, bytes, progress);
    slots_.push_back(std::make_unique<Slot>(std::move(charge)));
  }
}
auto MetadataCache::Describe(page_id_t id, std::shared_ptr<PageImage> body) -> std::shared_ptr<PageState> {
  Ensure(static_cast<size_t>(id) + 1);
  const bool progress = ProgressWork::Active();
  if (!budget_->memory_->Reserve(sizeof(PageState), progress)) throw MetadataCommitBusy("metadata version budget held");
  ResourceCharge charge(budget_->memory_, sizeof(PageState), progress);
  auto page = std::make_shared<PageState>();
  page->id_ = id;
  page->kind_ = body->kind_;
  page->generation_ = body->generation_;
  page->lsn_ = body->lsn_;
  page->memory_ = std::move(charge);
  page->body_ = std::move(body);
  std::lock_guard lock(mutex_);
  Track(page);
  return page;
}
auto MetadataCache::LockPosition(page_id_t id) -> std::unique_lock<std::mutex> {
  Slot *slot;
  {
    std::lock_guard lock(mutex_);
    slot = slots_.at(id).get();
  }
  return std::unique_lock(slot->io_);
}
auto MetadataCache::Get(const std::shared_ptr<PageState> &page) -> std::shared_ptr<const PageImage> {
  {
    std::lock_guard lock(mutex_);
    if (page->body_) {
      policy_.RecordAccess(page->frame_);
      return page->body_;
    }
  }
  auto position = LockPosition(page->id_);
  return LoadLocked(page, ImageUse::Read);
}
auto MetadataCache::LoadLocked(const std::shared_ptr<PageState> &page, ImageUse use)
    -> std::shared_ptr<const PageImage> {
  {
    std::lock_guard lock(mutex_);
    if (page->body_) {
      policy_.RecordAccess(page->frame_);
      return page->body_;
    }
    Require(page->reloadable_, "metadata version has no recoverable body");
  }
  auto image = NewImage(use);
  try {
    auto preparation = PrepareMetadataPages(backend_, executor_, {{page->id_, IOOperation::Read}}, false);
    auto &batch = *preparation.batch_;
    CheckMetadataAdmission(executor_.TrySubmit(batch));
    batch.Wait();
    const auto &op = batch.Result().operations_.front();
    if (op.error_) std::rethrow_exception(op.error_);
    Require(op.outcome_ == IOOutcome::Succeeded, "metadata body load incomplete");
    auto bytes = reinterpret_cast<const std::byte *>(batch.Buffer(0));
    auto stamp = CheckDiskPage(bytes, page->id_, page->lsn_);
    Require(stamp.generation_ == page->generation_ && stamp.lsn_ == page->lsn_ && stamp.kind_ == page->kind_,
            "metadata body load found a different version");
    PageBody body{};
    std::copy(bytes, bytes + BODY, body.begin());
    image->kind_ = stamp.kind_;
    image->generation_ = stamp.generation_;
    DecodeBody(body, max_value_, image.get());
    image->lsn_ = stamp.lsn_;
    std::memcpy(image->data_.data() + BODY, bytes + BODY, TRAILER);
  } catch (...) {
    LatchError(std::current_exception());
    throw;
  }
  {
    std::lock_guard lock(mutex_);
    page->body_ = image;
    Track(page);
    ++loads_;
    policy_.RecordAccess(page->frame_);
  }
  return image;
}
void MetadataCache::Publish(const std::shared_ptr<PageState> &page) {
  std::lock_guard lock(mutex_);
  page->kind_ = page->body_->kind_;
  page->generation_ = page->body_->generation_;
  page->lsn_ = page->body_->lsn_;
  policy_.Rekey(page->frame_, {static_cast<uint64_t>(page->id_), page->generation_, page->lsn_});
  auto &slot = *slots_[page->id_];
  slot.pending_ = page;
  if (!slot.queued_) {
    slot.queued_ = true;
    slot.prev_ = tail_;
    if (tail_ == INVALID_PAGE_ID)
      head_ = page->id_;
    else
      slots_[tail_]->next_ = page->id_;
    tail_ = page->id_;
  }
}
auto MetadataCache::Pending(size_t limit) -> std::vector<std::shared_ptr<PageState>> {
  std::lock_guard lock(mutex_);
  std::vector<std::shared_ptr<PageState>> result;
  for (auto id = head_; id != INVALID_PAGE_ID && result.size() < limit; id = slots_[id]->next_)
    result.push_back(slots_[id]->pending_);
  return result;
}
void MetadataCache::Unqueue(Slot &slot) {
  if (slot.prev_ == INVALID_PAGE_ID)
    head_ = slot.next_;
  else
    slots_[slot.prev_]->next_ = slot.next_;
  if (slot.next_ == INVALID_PAGE_ID)
    tail_ = slot.prev_;
  else
    slots_[slot.next_]->prev_ = slot.prev_;
  slot.prev_ = slot.next_ = INVALID_PAGE_ID;
  slot.queued_ = false;
  slot.pending_.reset();
}
auto MetadataCache::Preserve(const std::shared_ptr<PageState> &page) -> std::shared_ptr<const PageImage> {
  // Position lock held. Keep any still-referenced old body through admission.
  std::shared_ptr<PageState> old;
  {
    std::lock_guard lock(mutex_);
    old = slots_[page->id_]->disk_.lock();
  }
  return old && old != page ? LoadLocked(old, ImageUse::Preserve) : nullptr;
}
void MetadataCache::Overwrite(page_id_t id) {
  // Only an admitted write can invalidate the disk copy. IO is still protected
  // by the position lock and Preserve's body lease, including on write failure.
  std::lock_guard lock(mutex_);
  if (auto old = slots_[id]->disk_.lock()) {
    old->reloadable_ = false;
    policy_.SetEvictable(old->frame_, false);
  }
}
void MetadataCache::Durable(const std::shared_ptr<PageState> &page) {
  std::lock_guard lock(mutex_);
  slots_[page->id_]->disk_ = page;
  page->reloadable_ = true;
  policy_.SetEvictable(page->frame_, true);
  auto &slot = *slots_[page->id_];
  if (slot.pending_ == page) Unqueue(slot);
}
void MetadataCache::Close() {
  std::unique_lock lock(mutex_);
  closed_ = true;
  changed_.wait(lock, [&] { return calls_ == 0; });
}

// F09 keeps page persistence separate from transaction publication. Access is
// serialized by Impl::writeback_mutex_; F02 parallelizes pages within a batch.
class MetadataPageWriter {
 public:
  MetadataPageWriter(MetadataBackend &backend, IOExecutor &executor) : backend_(backend), executor_(executor) {}

  auto Write(std::shared_ptr<const MetadataVersion> view, size_t max_pages) -> MetadataWritebackResult {
    if (scrub_) {
      scrub_->Wait();
      try {
        FinishScrub();
      } catch (...) {
        // This read was already admitted by the scanner. A writer taking over
        // its completion must report the IO failure before starting page writes.
        return {MetadataWritebackOutcome::Failed, 0, std::current_exception()};
      }
    }
    auto cache = view->cache_;
    auto pages = cache->Pending(max_pages);
    view.reset();
    if (pages.empty()) return {MetadataWritebackOutcome::Clean, 0, nullptr};
    std::vector<MetadataPageRequest> requests;
    std::vector<Stamp> versions;
    std::vector<std::unique_lock<std::mutex>> positions;
    std::vector<std::shared_ptr<const PageImage>> old_bodies;
    requests.reserve(pages.size());
    versions.reserve(pages.size());
    positions.reserve(pages.size());
    old_bodies.reserve(pages.size());
    for (const auto &page : pages) {
      if (durable_.size() <= static_cast<size_t>(page->id_)) durable_.resize(page->id_ + 1);
      positions.push_back(cache->LockPosition(page->id_));
      try {
        old_bodies.push_back(cache->Preserve(page));
      } catch (const MetadataCommitBusy &) {
        if (requests.empty()) throw;
        positions.pop_back();
        break;  // Flush the prepared prefix to release dirty image pressure.
      }
      requests.push_back({page->id_, IOOperation::Write});
      versions.push_back({page->generation_, page->lsn_});
    }
    pages.resize(requests.size());
    auto preparation = PrepareMetadataPages(backend_, executor_, requests, true);
    auto &batch = *preparation.batch_;
    for (size_t i = 0; i < requests.size(); i++) {
      const auto hold = cache->Get(pages[i]);
      const auto &page = *hold;
      auto body = EncodeBody(page);
      auto *buffer = batch.Buffer(i);
      std::memcpy(buffer, body.data(), BODY);
      std::memcpy(buffer + BODY, page.data_.data() + BODY, TRAILER);
    }
    // Canonical bytes now belong to F02. No need to retain unrelated old pages
    // while the device runs; their version stamps were captured before Submit.
    CheckMetadataAdmission(executor_.TrySubmit(batch));
    for (const auto &page : pages) cache->Overwrite(page->id_);
    batch.Wait();
    const auto &result = batch.Result();
    if (!result.writes_durable_) {
      auto error = result.flush_error_;
      for (const auto &operation : result.operations_) {
        if (operation.error_) {
          error = operation.error_;
          break;
        }
      }
      return {MetadataWritebackOutcome::Failed, requests.size(), error};
    }
    for (size_t i = 0; i < requests.size(); i++) {
      durable_[requests[i].page_id_] = versions[i];
      cache->Durable(pages[i]);
    }
    return {MetadataWritebackOutcome::Durable, requests.size(), nullptr};
  }

  void Recovered(size_t id, uint64_t generation, uint64_t lsn) {
    if (durable_.size() <= id) durable_.resize(id + 1);
    durable_[id] = {generation, lsn};
  }
  auto Scrub(const std::shared_ptr<const MetadataVersion> &view) -> bool {
    if (scrub_) {
      if (!scrub_->WaitFor(std::chrono::milliseconds(0))) return false;
      FinishScrub();
      return true;
    }
    if (scrub_cursor_ >= durable_.size()) {
      scrub_cursor_ = 0;
      return true;
    }
    const auto id = scrub_cursor_;
    if (id >= view->pages_.size() || durable_[id].lsn_ == 0) {
      ++scrub_cursor_;
      return true;
    }
    auto prepared = PrepareMetadataPages(backend_, executor_, {{static_cast<page_id_t>(id), IOOperation::Read}}, false);
    auto batch = std::move(*prepared.batch_);
    CheckMetadataAdmission(executor_.TrySubmit(batch));
    scrub_id_ = id;
    scrub_generation_ = durable_[id].generation_;
    scrub_lsn_ = durable_[id].lsn_;
    scrub_.emplace(std::move(batch));
    ++scrub_cursor_;
    return false;
  }
  void FinishScrub() {
    const auto &r = scrub_->Result().operations_.front();
    if (r.error_) std::rethrow_exception(r.error_);
    Require(r.outcome_ == IOOutcome::Succeeded, "metadata scrub read incomplete");
    const auto *p = reinterpret_cast<const std::byte *>(scrub_->Buffer(0));
    const auto stamp = CheckDiskPage(p, scrub_id_, scrub_lsn_);
    Require(stamp.generation_ == scrub_generation_ && stamp.lsn_ == scrub_lsn_,
            "metadata scrub page version changed while protected");
    scrub_.reset();
  }

 private:
  std::optional<IOBatch> scrub_;
  size_t scrub_cursor_{0}, scrub_id_{0};
  uint64_t scrub_generation_{0}, scrub_lsn_{0};
  struct Stamp {
    uint64_t generation_{0};
    uint64_t lsn_{0};
  };
  MetadataBackend &backend_;
  IOExecutor &executor_;
  std::vector<Stamp> durable_;
};

struct MetadataBatchHeader {
  uint32_t kind_;
  uint64_t previous_;
  uint32_t pages_;
  uint32_t count_;
};

auto EncodeHeader(const MetadataBatchHeader &h, const MetadataOptions &options) -> std::vector<std::byte> {
  ByteWriter header;
  header.PutBytes(FORMAT_MAGIC, 8);
  header.PutU32(FORMAT_VERSION);
  header.PutU32(h.kind_);
  header.PutU32(BUSTUB_PAGE_SIZE);
  header.PutU32(24);
  header.PutU32(options.page_limit_);
  header.PutU32(options.max_value_bytes_);
  header.PutU64(h.previous_);
  header.PutU32(h.pages_);
  header.PutU32(h.count_);
  return header.Take();
}

auto ReadHeader(const JournalRecords &records, const MetadataOptions &options) -> MetadataBatchHeader {
  Require(!records.empty(), "missing metadata batch header");
  ByteReader header(records[0]);
  auto magic = header.ReadBytes(8);
  Require(std::memcmp(magic.data(), FORMAT_MAGIC, 8) == 0, "unknown metadata batch");
  const auto format = header.ReadU32();
  const auto kind = header.ReadU32();
  if (format != FORMAT_VERSION || header.ReadU32() != BUSTUB_PAGE_SIZE || header.ReadU32() != 24 ||
      header.ReadU32() != options.page_limit_ || header.ReadU32() != options.max_value_bytes_) {
    throw MetadataError(MetadataErrorCode::InvalidFormat, "metadata format/geometry does not match");
  }
  MetadataBatchHeader result{kind, header.ReadU64(), header.ReadU32(), header.ReadU32()};
  Require(header.Empty() && kind <= CHECKPOINT && result.pages_ > 0 && result.pages_ <= options.page_limit_ &&
              records.size() == result.count_ + 1ULL && (kind != CHECKPOINT || result.count_ == 0),
          "invalid metadata batch header");
  return result;
}

struct CheckpointRecoveryPlan {
  uint64_t covered_{0};
  uint32_t pages_{0};
  uint64_t last_data_{0};
  uint32_t high_water_{0};
  // These slots are rebuilt from the suffix, never trusted as checkpoint pages.
  std::vector<bool> modified_;
};

void InspectCheckpointBatch(uint64_t lsn, const JournalRecords &records, const MetadataOptions &options,
                            CheckpointRecoveryPlan *plan) {
  const auto h = ReadHeader(records, options);
  if (plan->covered_ == 0) {
    Require(h.kind_ == CHECKPOINT && h.previous_ > 0 && h.previous_ < lsn, "missing referenced metadata checkpoint");
    plan->covered_ = plan->last_data_ = h.previous_;
    plan->pages_ = plan->high_water_ = h.pages_;
    plan->modified_.resize(h.pages_);
    return;
  }
  Require(h.previous_ == plan->last_data_ && lsn > h.previous_ && h.pages_ >= plan->high_water_,
          "checkpoint suffix history mismatch");
  if (h.kind_ == CHECKPOINT) {
    Require(h.pages_ == plan->high_water_, "checkpoint changed page high-water");
    return;
  }
  Require(h.kind_ == 1, "metadata creation appears after checkpoint");
  plan->modified_.resize(h.pages_);
  for (size_t n = 1; n < records.size(); ++n) {
    ByteReader record(records[n]);
    if (record.ReadU32() == PAYLOAD_RECORD) continue;
    const auto id = record.ReadU32();
    Require(id < h.pages_, "checkpoint suffix page is out of range");
    plan->modified_[id] = true;
  }
  plan->last_data_ = lsn;
  plan->high_water_ = h.pages_;
}

struct PreparedPages {
  JournalRecords records_;
  std::vector<std::pair<page_id_t, PageBody>> bodies_;
};

auto Prepare(const MetadataVersion *base, const MetadataVersion &working, const MetadataPager &pager,
             const MetadataOptions &options, uint64_t previous_lsn, uint64_t checkpoint_lsn) -> PreparedPages {
  PreparedPages prepared;
  prepared.records_.emplace_back();
  const auto &dirty = pager.Dirty();
  uint64_t bytes = 48;
  for (const auto &[id, image] : dirty) {
    const auto &page = *image;
    auto body = EncodeBody(page);
    const auto before_hold = base != nullptr && static_cast<size_t>(id) < base->pages_.size()
                                 ? base->cache_->Get(base->pages_[id])
                                 : nullptr;
    const PageImage *before = before_hold.get();
    PageBody old{};
    if (before != nullptr) {
      old = EncodeBody(*before);
      if (before->kind_ == page.kind_ && before->generation_ == page.generation_ && old == body) {
        continue;
      }
    }
    ByteWriter patch;
    uint32_t spans = 0;
    for (size_t start = 0; start < BODY;) {
      if (body[start] == old[start]) {
        start++;
        continue;
      }
      auto end = start + 1;
      while (end < BODY && body[end] != old[end]) {
        end++;
      }
      patch.PutU32(static_cast<uint32_t>(start));
      patch.PutU32(static_cast<uint32_t>(end - start));
      patch.PutBytes(body.data() + start, end - start);
      spans++;
      start = end;
    }
    bool full = before == nullptr || before->lsn_ <= checkpoint_lsn || before->kind_ != page.kind_ ||
                before->generation_ != page.generation_ || patch.Data().size() >= BODY;
    ByteWriter record;
    record.PutU32(full ? FULL : PATCH);
    record.PutU32(static_cast<uint32_t>(id));
    record.PutU32(static_cast<uint32_t>(page.kind_));
    record.PutU64(page.generation_);
    record.PutU64(before == nullptr ? 0 : before->generation_);
    record.PutU64(before == nullptr ? 0 : before->lsn_);
    record.PutU32(Crc32c(body.data(), BODY));
    record.PutU32(full ? 0 : spans);
    if (full) {
      record.PutBytes(body.data(), BODY);
    } else {
      record.PutBytes(patch.Data());
    }
    bytes += record.Data().size();
    if (bytes > options.max_batch_bytes_) {
      throw MetadataError(MetadataErrorCode::ResourceUnavailable, "metadata WAL batch budget exhausted");
    }
    prepared.records_.push_back(record.Take());
    prepared.bodies_.emplace_back(static_cast<page_id_t>(id), body);
  }
  prepared.records_[0] =
      EncodeHeader({base == nullptr ? 0U : 1U, previous_lsn, static_cast<uint32_t>(working.pages_.size()),
                    static_cast<uint32_t>(prepared.bodies_.size())},
                   options);
  return prepared;
}

// Validate references before exposing recovered state, so a damaged graph cannot
// turn a production lookup into an unbounded traversal.
void Validate(const MetadataVersion &version, const MetadataOptions &options, RecordSpaceIndex &spaces) {
  KeyCompare compare;
  MetadataPager pager(version);
  Require(!version.pages_.empty() && pager.Image(0)->kind_ == PageKind::Root, "missing metadata root");
  const auto header_holder = pager.Image(0);
  auto *header = header_holder->data_.data();
  Require(Load<uint32_t>(header, 4) == version.pages_.size(), "metadata allocator high-water mismatch");
  std::set<page_id_t> visited{0};
  auto visit = [&](page_id_t id, PageKind kind) {
    Require(pager.Image(id)->kind_ == kind && visited.insert(id).second, "metadata page kind/ownership/cycle mismatch");
  };
  auto free = Load<page_id_t>(header, 8);
  while (free != INVALID_PAGE_ID) {
    visit(free, PageKind::Free);
    free = Load<page_id_t>(pager.Image(free)->data_.data(), 0);
  }
  std::set<uint64_t> live_values;
  auto records = Load<page_id_t>(header, 12);
  while (records != INVALID_PAGE_ID) {
    visit(records, PageKind::Records);
    const auto records_holder = pager.Image(records);
    spaces.Set(records, SummarizeRecords(*records_holder));
    const auto *data = records_holder->data_.data();
    auto count = Load<uint32_t>(data, 4);
    for (uint32_t i = 0; i < count; i++) {
      auto slot = ReadSlot(data, i);
      if (slot.total_ == DELETED) {
        continue;
      }
      Require(slot.total_ <= options.max_value_bytes_, "metadata value exceeds format limit");
      live_values.insert(RID(records, i).Get());
      auto overflow = slot.overflow_;
      uint64_t total = slot.size_;
      while (overflow != INVALID_PAGE_ID) {
        visit(overflow, PageKind::Overflow);
        const auto part_holder = pager.Image(overflow);
        const auto *part = part_holder->data_.data();
        total += Load<uint32_t>(part, 4);
        overflow = Load<page_id_t>(part, 0);
      }
      Require(total == slot.total_, "metadata value chain length mismatch");
    }
    records = Load<page_id_t>(data, 0);
  }
  std::vector<page_id_t> pending;
  auto root = Load<page_id_t>(header, 0);
  if (root != INVALID_PAGE_ID) {
    pending.push_back(root);
  }
  std::set<page_id_t> leaves;
  while (!pending.empty()) {
    auto id = pending.back();
    pending.pop_back();
    visit(id, PageKind::Tree);
    auto guard = pager.ReadPage(id);
    if (guard.As<BPlusTreePage>()->IsLeafPage()) {
      leaves.insert(id);
      auto *leaf = guard.As<Leaf>();
      for (int i = 0; i < leaf->GetSize(); i++) {
        Require(live_values.erase(leaf->ValueAt(i).Get()) == 1, "metadata index/value ownership mismatch");
      }
    } else {
      auto *node = guard.As<Internal>();
      for (int i = 0; i < node->GetSize(); i++) {
        pending.push_back(node->ValueAt(i));
      }
    }
  }
  Require(live_values.empty() && visited.size() == version.pages_.size(), "unreachable metadata pages/values");
  if (!leaves.empty()) {
    // Each leaf must occur exactly once in the next-leaf chain.
    std::set<page_id_t> linked;
    auto first = root;
    while (!reinterpret_cast<const BPlusTreePage *>(pager.Image(first)->data_.data())->IsLeafPage()) {
      first = reinterpret_cast<const Internal *>(pager.Image(first)->data_.data())->ValueAt(0);
    }
    for (auto id = first; id != INVALID_PAGE_ID;) {
      Require(leaves.count(id) != 0 && linked.insert(id).second, "metadata leaf link cycle or wrong target");
      id = reinterpret_cast<const Leaf *>(pager.Image(id)->data_.data())->GetNextPageId();
    }
    Require(linked.size() == leaves.size(), "metadata leaf chain omits a subtree");
    auto tree = TreeFor(&pager);
    std::optional<TreeKey> previous;
    for (auto it = tree.Begin(); !it.IsEnd(); ++it) {
      auto entry = *it;
      Require(!previous || compare(*previous, entry.first) < 0, "metadata leaf chain order mismatch");
      previous = entry.first;
    }
  }
}
}  // namespace

struct MetadataEngine::Impl {
  Impl(BootstrapStore &bootstrap, const JournalIdentity &identity, const JournalOptions &journal_options,
       const MetadataOptions &options)
      : bootstrap_(bootstrap),
        journal_identity_(identity),
        executor_(*bootstrap.BindRegions().executor_),
        regions_(bootstrap),
        backend_(regions_),
        page_writer_(backend_, executor_),
        journal_(bootstrap, identity, journal_options),
        options_(options),
        cache_(std::make_shared<MetadataCache>(backend_, executor_, options)),
        record_space_(ResourceAccount::Create(options.memory_budget_)) {
    completion_units_ = 1 + (std::min(options.max_batch_bytes_, journal_options.max_batch_bytes_) +
                             uint64_t{journal_options.max_records_per_batch_} * 16 + journal_options.unit_bytes_ - 85) /
                                (journal_options.unit_bytes_ - 84);
    if (options.page_limit_ < 4 || options.page_limit_ > backend_.PageCapacity() ||
        options.page_limit_ > static_cast<uint32_t>(std::numeric_limits<page_id_t>::max()) ||
        options.max_live_pages_ < 2 || options.max_value_bytes_ >= DELETED || options.max_value_bytes_ == 0 ||
        options.max_batch_bytes_ < BODY + 128 || journal_options.max_record_bytes_ < BODY + 44 ||
        journal_options.max_records_per_batch_ < 2 || journal_options.max_batch_bytes_ < BODY + 92) {
      throw std::invalid_argument("invalid metadata capacity or admission limits");
    }
  }

  void Replay(uint64_t lsn, const JournalRecords &records) {
    const auto h = ReadHeader(records, options_);
    const auto pages = h.pages_;
    Require(h.previous_ == lsn_ && lsn > lsn_, "metadata batch history mismatch");
    if (h.kind_ == CHECKPOINT) {
      Require(published_ && h.pages_ == published_->pages_.size(), "checkpoint has no matching metadata state");
      return;
    }
    Require(h.kind_ == (published_ ? 1U : 0U), "metadata creation/transaction order mismatch");
    auto next = published_ ? std::make_shared<MetadataVersion>(*published_) : std::make_shared<MetadataVersion>();
    next->cache_ = cache_;
    cache_->Ensure(pages);
    Require(pages >= next->pages_.size(), "metadata page high-water went backwards");
    next->pages_.resize(pages);
    std::set<uint32_t> changed;
    for (size_t i = 1; i < records.size(); i++) {
      ByteReader record(records[i]);
      auto type = record.ReadU32();
      if (type == PAYLOAD_RECORD) continue;
      auto id = record.ReadU32();
      auto image = cache_->NewImage();
      image->kind_ = static_cast<PageKind>(record.ReadU32());
      image->generation_ = record.ReadU64();
      auto base_generation = record.ReadU64();
      auto base_lsn = record.ReadU64();
      auto crc = record.ReadU32();
      auto spans = record.ReadU32();
      Require(id < pages && changed.insert(id).second && image->generation_ != 0, "invalid metadata page record");
      auto before = next->pages_[id];
      const bool from_checkpoint = restoring_checkpoint_ && id < checkpoint_pages_ && !before;
      Require(from_checkpoint ? type == FULL && base_generation > 0 && base_lsn > 0 && base_lsn <= checkpoint_lsn_
                              : (before ? before->generation_ == base_generation && before->lsn_ == base_lsn
                                        : base_generation == 0 && base_lsn == 0),
              "metadata redo base is missing");
      PageBody body{};
      if (type == FULL) {
        Require(spans == 0 && record.Remaining() == BODY, "invalid metadata full image");
        auto bytes = record.ReadBytes(BODY);
        std::copy(bytes.begin(), bytes.end(), body.begin());
      } else {
        Require(type == PATCH && before && before->generation_ == image->generation_ && before->kind_ == image->kind_ &&
                    spans > 0,
                "invalid metadata patch basis");
        body = EncodeBody(*cache_->Get(before));
        size_t end = 0;
        for (uint32_t n = 0; n < spans; n++) {
          auto offset = record.ReadU32();
          auto size = record.ReadU32();
          Require(offset >= end && offset <= BODY && size > 0 && size <= BODY - offset, "invalid metadata patch range");
          auto bytes = record.ReadBytes(size);
          std::copy(bytes.begin(), bytes.end(), body.begin() + offset);
          end = offset + size;
        }
      }
      Require(record.Empty() && crc == Crc32c(body.data(), BODY), "metadata reconstructed page checksum mismatch");
      DecodeBody(body, options_.max_value_bytes_, image.get());
      Seal(image.get(), static_cast<page_id_t>(id), lsn, body);
      next->pages_[id] = cache_->Describe(static_cast<page_id_t>(id), std::move(image));
      cache_->Publish(next->pages_[id]);
    }
    if (!restoring_checkpoint_) {
      for (const auto &page : next->pages_) {
        Require(page != nullptr, "metadata page allocation lacks a full image");
      }
    }
    published_ = std::move(next);
    lsn_ = lsn;
    for (;;) {
      const auto result = page_writer_.Write(published_, 1);
      if (result.outcome_ == MetadataWritebackOutcome::Clean) break;
      if (result.outcome_ == MetadataWritebackOutcome::Failed) std::rethrow_exception(result.error_);
    }
  }

  void LoadCheckpoint(const CheckpointRecoveryPlan &plan) {
    Require(plan.covered_ != 0, "checkpoint reference points to an empty Journal tail");
    auto next = std::make_shared<MetadataVersion>();
    next->cache_ = cache_;
    next->pages_.resize(plan.pages_);
    for (uint32_t id = 0; id < plan.pages_; ++id) {
      if (plan.modified_[id]) {
        continue;
      }
      auto preparation = PrepareMetadataPages(backend_, executor_, {{static_cast<page_id_t>(id), IOOperation::Read}}, false);
      auto &batch = *preparation.batch_;
      CheckMetadataAdmission(executor_.TrySubmit(batch));
      batch.Wait();
      const auto &result = batch.Result().operations_.front();
      if (result.error_) {
        std::rethrow_exception(result.error_);
      }
      Require(result.outcome_ == IOOutcome::Succeeded, "checkpoint page read did not complete");
      const auto *bytes = reinterpret_cast<const std::byte *>(batch.Buffer(0));
      PageBody body{};
      std::copy(bytes, bytes + BODY, body.begin());
      const auto stamp = CheckDiskPage(bytes, id, plan.covered_);
      auto page = cache_->NewImage();
      page->kind_ = stamp.kind_;
      page->generation_ = stamp.generation_;
      const auto page_lsn = stamp.lsn_;
      DecodeBody(body, options_.max_value_bytes_, page.get());
      page->lsn_ = page_lsn;
      std::memcpy(page->data_.data() + BODY, bytes + BODY, TRAILER);
      page_writer_.Recovered(id, page->generation_, page_lsn);
      next->pages_[id] = cache_->Describe(static_cast<page_id_t>(id), std::move(page));
      cache_->Durable(next->pages_[id]);
    }
    checkpoint_lsn_ = lsn_ = plan.covered_;
    checkpoint_pages_ = plan.pages_;
    restoring_checkpoint_ = true;
    published_ = std::move(next);
  }

  auto Publish(const MetadataVersion *base, std::shared_ptr<MetadataVersion> next, MetadataPager *pager,
               const std::vector<MetadataPayloadMutation> &payloads = {}) -> JournalResult {
    auto prepared = Prepare(base, *next, *pager, options_, lsn_, checkpoint_lsn_);
    if (base != nullptr) {
      std::set<page_id_t> changed;
      for (const auto &entry : prepared.bodies_) {
        changed.insert(entry.first);
      }
      for (const auto &[id, image] : pager->Dirty()) {
        if (static_cast<size_t>(id) < base->pages_.size() && changed.count(id) == 0)
          next->pages_[id] = base->pages_[id];
      }
    }
    JournalRecords bodies;
    for (const auto &payload : payloads) {
      if (payload.bytes_) {
        ByteWriter w;
        w.PutU32(PAYLOAD_RECORD);
        w.PutBytes(*payload.bytes_);
        bodies.push_back(w.Take());
      }
    }
    if (!bodies.empty()) {
      prepared.records_.insert(prepared.records_.begin() + 1, std::make_move_iterator(bodies.begin()),
                               std::make_move_iterator(bodies.end()));
      prepared.records_[0] = EncodeHeader(
          {1, lsn_, static_cast<uint32_t>(next->pages_.size()), static_cast<uint32_t>(prepared.records_.size() - 1)},
          options_);
    }
    const bool completion = !payloads.empty() && bodies.empty();
    auto submission = payloads.empty() ? journal_.TryAppend(prepared.records_)
                                       : journal_.AppendPayload(prepared.records_,
                                                                next->payloads_.size() * completion_units_, completion);
    CheckMetadataJournalAdmission(submission.admission_);
    submission.ticket_->Wait();
    auto result = submission.ticket_->Result();
    if (result.outcome_ != JournalOutcome::Durable) {
      std::lock_guard<std::mutex> lock(view_mutex_);
      ready_ = false;
      return result;
    }
    for (const auto &payload : payloads) {
      if (payload.bytes_)
        Require(next->payloads_.at(PayloadIdentity(payload.key_)).ref_.batch_ == result.begin_,
                "serialized payload append changed position");
    }
    journal_.SetCompletionReserve(next->payloads_.size() * completion_units_);
    // No allocation after durability: all images, directory and body buffers
    // already exist. Seal page images with the confirmed F07 LSN; payload
    // locators were reserved by this sole writer and checked above.
    for (const auto &entry : prepared.bodies_) {
      auto *page = pager->Dirty().at(entry.first).get();
      Seal(page, entry.first, result.begin_, entry.second);
      cache_->Publish(next->pages_[entry.first]);
    }
    {
      std::lock_guard<std::mutex> lock(view_mutex_);
      pager->PublishSpaces();
      published_ = std::move(next);
      lsn_ = result.begin_;
      ready_ = true;
    }
    return result;
  }

  BootstrapStore &bootstrap_;
  JournalIdentity journal_identity_;
  IOExecutor &executor_;
  RegionManager regions_;
  MetadataBackend backend_;
  MetadataPageWriter page_writer_;
  uint64_t scrub_journal_cursor_{0};
  bool scrub_pages_{true};
  std::optional<JournalPayloadRead> scrub_journal_;
  JournalService journal_;
  MetadataOptions options_;
  std::shared_ptr<MetadataCache> cache_;
  RecordSpaceIndex record_space_;
  std::mutex writer_mutex_;
  std::mutex writeback_mutex_;
  mutable std::mutex view_mutex_;
  std::shared_ptr<const MetadataVersion> published_;
  uint64_t completion_units_{0};
  uint64_t lsn_{0};
  uint64_t checkpoint_lsn_{0};
  uint32_t checkpoint_pages_{0};
  bool restoring_checkpoint_{false};
  bool checkpointing_{false};
  bool ready_{false};
  bool started_{false};
};

MetadataSnapshot::MetadataSnapshot(std::shared_ptr<const MetadataVersion> version) : version_(std::move(version)) {}
auto MetadataSnapshot::Get(const MetadataKey &key) const -> std::optional<std::vector<std::byte>> {
  MetadataPager pager(*version_);
  auto tree = TreeFor(&pager);
  std::vector<RID> result;
  if (!tree.GetValue(EncodeKey(key), &result)) {
    return std::nullopt;
  }
  return ReadValue(pager, result.front());
}
auto MetadataSnapshot::GetFloor(const MetadataKey &upper) const -> std::optional<MetadataEntry> {
  MetadataPager pager(*version_);
  auto tree = TreeFor(&pager);
  const auto entry = tree.GetFloor(EncodeKey(upper));
  if (!entry) {
    return std::nullopt;
  }
  return MetadataEntry{DecodeKey(entry->first), ReadValue(pager, entry->second)};
}
namespace {
auto ScanMetadata(const MetadataVersion &version, const MetadataKey &lower, const MetadataKey *upper, size_t limit)
    -> std::vector<MetadataEntry> {
  if (limit == 0) {
    throw std::invalid_argument("metadata scan limit must be positive");
  }
  MetadataPager pager(version);
  auto tree = TreeFor(&pager);
  const auto stop = upper == nullptr ? std::nullopt : std::optional(EncodeKey(*upper));
  std::vector<MetadataEntry> result;
  for (auto it = tree.Begin(EncodeKey(lower)); !it.IsEnd() && result.size() < limit; ++it) {
    auto entry = *it;
    if (stop && KeyCompare{}(entry.first, *stop) >= 0) break;
    result.push_back({DecodeKey(entry.first), ReadValue(pager, entry.second)});
  }
  return result;
}
}  // namespace
auto MetadataSnapshot::Scan(const MetadataKey &lower, size_t limit) const -> std::vector<MetadataEntry> {
  return ScanMetadata(*version_, lower, nullptr, limit);
}
auto MetadataSnapshot::Scan(const MetadataKey &lower, const MetadataKey &upper, size_t limit) const
    -> std::vector<MetadataEntry> {
  return ScanMetadata(*version_, lower, &upper, limit);
}
MetadataEngine::MetadataEngine(BootstrapStore &bootstrap, const JournalIdentity &identity,
                               const JournalOptions &journal_options, const MetadataOptions &options)
    : impl_(std::make_unique<Impl>(bootstrap, identity, journal_options, options)) {}
MetadataEngine::~MetadataEngine() { Close(); }
void MetadataEngine::Create() {
  auto &s = *impl_;
  std::lock_guard<std::mutex> writer(s.writer_mutex_);
  if (s.started_) {
    throw MetadataError(MetadataErrorCode::NotReady, "metadata engine already started");
  }
  s.started_ = true;
  auto next = std::make_shared<MetadataVersion>();
  next->cache_ = s.cache_;
  auto header = s.cache_->NewImage();
  header->kind_ = PageKind::Root;
  Store(header->data_.data(), 0, INVALID_PAGE_ID);
  Store(header->data_.data(), 4, uint32_t{1});
  Store(header->data_.data(), 8, INVALID_PAGE_ID);
  Store(header->data_.data(), 12, INVALID_PAGE_ID);
  next->pages_.push_back(s.cache_->Describe(0, header));
  MetadataPager pager(*next, s.options_.page_limit_);
  pager.Mutable(0);
  s.journal_.Create();
  auto result = s.Publish(nullptr, next, &pager);
  if (result.outcome_ != JournalOutcome::Durable) {
    if (result.error_) {
      std::rethrow_exception(result.error_);
    }
    throw MetadataError(MetadataErrorCode::NotReady, "metadata creation was not confirmed durable");
  }
}
void MetadataEngine::Open() {
  auto &s = *impl_;
  std::lock_guard<std::mutex> writer(s.writer_mutex_);
  if (s.started_) {
    throw MetadataError(MetadataErrorCode::NotReady, "metadata engine already started");
  }
  s.started_ = true;
  try {
    const auto checkpoint = s.bootstrap_.MetadataCheckpoint();
    if (checkpoint) {
      Require(checkpoint->journal_ == s.journal_identity_, "checkpoint belongs to a different Journal");
      CheckpointRecoveryPlan plan;
      s.journal_.OpenFrom(
          checkpoint->position_,
          [&](uint64_t lsn, const JournalRecords &records) { InspectCheckpointBatch(lsn, records, s.options_, &plan); },
          [&](uint64_t lsn, const JournalRecords &records) {
            if (lsn == checkpoint->position_) {
              s.LoadCheckpoint(plan);
            } else {
              s.Replay(lsn, records);
            }
          });
      Require(plan.covered_ != 0, "checkpoint reference has no complete batch");
      Require(s.journal_.CheckpointRef(checkpoint->position_).logical_ == checkpoint->logical_,
              "checkpoint and Journal position formats disagree");
    } else {
      s.journal_.Open([&](uint64_t lsn, const JournalRecords &records) { s.Replay(lsn, records); });
    }
    Require(s.published_ != nullptr, "Journal has no committed metadata format");
    Validate(*s.published_, s.options_, s.record_space_);
    // Reconstruct only the FINAL live payload directory after all metadata redo.
    // A completion in the suffix may have removed a checkpoint's old reference.
    auto recovered = std::make_shared<MetadataVersion>(*s.published_);
    MetadataSnapshot snapshot(recovered);
    MetadataKey cursor{PAYLOAD_NAMESPACE, 0, 0};
    for (;;) {
      const auto entries = snapshot.Scan(cursor, 64);
      bool done = entries.empty();
      for (const auto &entry : entries) {
        if (entry.key_.category_ >= (uint64_t{255} << 56)) {
          done = true;
          break;
        }
        Require(entry.value_.size() == 16, "invalid persistent payload reference");
        ByteReader r(entry.value_);
        JournalPayloadRef ref{r.ReadU64(), r.ReadU32(), r.ReadU32()};
        auto payload = s.journal_.RetainPayload(ref);
        IOReadBudget budget;
        auto read = s.journal_.ReadPayload(payload, budget, {}, {});
        read.Wait();
        DecodeMetadataPayload(read);
        MetadataKey key{entry.key_.category_ & ((uint64_t{1} << 56) - 1), entry.key_.owner_, entry.key_.item_};
        Require(ref.bytes_ >= 4, "invalid persistent payload byte length");
        recovered->payload_bytes_ += ref.bytes_ - 4;
        recovered->payloads_.emplace(PayloadIdentity(key), std::move(payload));
        cursor = entry.key_;
        if (++cursor.item_ == 0 && ++cursor.owner_ == 0) ++cursor.category_;
      }
      if (done) break;
    }
    s.published_ = std::move(recovered);
    s.journal_.SetCompletionReserve(s.published_->payloads_.size() * s.completion_units_);
    if (checkpoint) {
      // Finish publication interrupted after bootstrap persistence but before
      // retirement. The referenced checkpoint and its suffix are now validated.
      s.journal_.RetireBefore(checkpoint->position_);
    }
    s.restoring_checkpoint_ = false;
    std::lock_guard<std::mutex> view(s.view_mutex_);
    s.ready_ = true;
  } catch (...) {
    s.cache_->Close();
    s.journal_.Close();
    s.published_.reset();
    s.record_space_.Clear();
    throw;
  }
}
auto MetadataEngine::Read() const -> MetadataSnapshot {
  std::lock_guard<std::mutex> view(impl_->view_mutex_);
  if (!impl_->ready_) {
    throw MetadataError(MetadataErrorCode::NotReady, "metadata engine is not ready");
  }
  return MetadataSnapshot(impl_->published_);
}
void MetadataEngine::CheckBatch(const std::vector<MetadataMutation> &mutations) const {
  const auto &s = *impl_;
  uint64_t bytes = 0;
  for (const auto &mutation : mutations) {
    auto size = mutation.value_ ? mutation.value_->size() : 0;
    if (size > s.options_.max_value_bytes_ || size > s.options_.max_batch_bytes_ - bytes) {
      throw MetadataError(MetadataErrorCode::ResourceUnavailable, "metadata input budget exceeded");
    }
    bytes += size;
    if (s.options_.max_batch_bytes_ - bytes < 32) {
      throw MetadataError(MetadataErrorCode::ResourceUnavailable, "metadata operation budget exceeded");
    }
    bytes += 32;
  }
}
auto MetadataEngine::Commit(const MetadataSnapshot &base, const std::vector<MetadataMutation> &mutations)
    -> JournalResult {
  return Commit(base, mutations, {});
}
auto MetadataEngine::Commit(const MetadataSnapshot &base, const std::vector<MetadataMutation> &mutations,
                            const std::vector<MetadataPayloadMutation> &payloads) -> JournalResult {
  ProgressWork progress(!payloads.empty() && std::none_of(payloads.begin(), payloads.end(),
                                                          [](const auto &p) { return p.bytes_.has_value(); }));
  auto &s = *impl_;
  std::lock_guard<std::mutex> writer(s.writer_mutex_);
  {
    std::lock_guard<std::mutex> view(s.view_mutex_);
    if (!s.ready_) {
      throw MetadataError(MetadataErrorCode::NotReady, "metadata engine is not ready");
    }
    if (s.checkpointing_) {
      throw MetadataCommitBusy("metadata checkpoint is excluding modifications");
    }
    if (base.version_ != s.published_) {
      throw MetadataViewConflict();
    }
  }
  if (mutations.empty() && payloads.empty()) {
    throw std::invalid_argument("metadata transaction must be nonempty");
  }
  for (const auto &mutation : mutations) {
    if ((mutation.key_.category_ >> 56) == 254)
      throw std::invalid_argument("metadata key belongs to payload directory");
  }
  auto updates = mutations;
  auto next = std::make_shared<MetadataVersion>(*base.version_);
  uint32_t ordinal = 1;
  const bool additions =
      std::any_of(payloads.begin(), payloads.end(), [](const auto &p) { return p.bytes_.has_value(); });
  const auto position = additions ? s.journal_.NextAppendPosition() : 0;
  std::set<PayloadKey> seen;
  for (const auto &payload : payloads) {
    auto key = PayloadStorageKey(payload.key_);
    if (!seen.insert(PayloadIdentity(payload.key_)).second) throw std::invalid_argument("duplicate payload mutation");
    if (const auto old = next->payloads_.find(PayloadIdentity(payload.key_)); old != next->payloads_.end()) {
      Require(old->second.ref_.bytes_ >= 4 && next->payload_bytes_ >= old->second.ref_.bytes_ - 4,
              "metadata payload byte accounting mismatch");
      next->payload_bytes_ -= old->second.ref_.bytes_ - 4;
      next->payloads_.erase(old);
    }
    if (payload.bytes_) {
      if (payload.bytes_->empty() || payload.bytes_->size() > UINT32_MAX - 4)
        throw std::invalid_argument("invalid payload length");
      if (base.version_->payloads_.count(PayloadIdentity(payload.key_)))
        throw std::invalid_argument("payload identity reused");
      JournalPayloadRef ref{position, ordinal++, static_cast<uint32_t>(payload.bytes_->size() + 4)};
      ByteWriter w;
      w.PutU64(ref.batch_);
      w.PutU32(ref.record_);
      w.PutU32(ref.bytes_);
      updates.push_back({key, w.Take()});
      next->payload_bytes_ += payload.bytes_->size();
      next->payloads_.emplace(PayloadIdentity(payload.key_), s.journal_.RetainPayload(ref));
    } else {
      updates.push_back({key, std::nullopt});
    }
  }
  CheckBatch(updates);
  RecordSpaceIndex delta(s.record_space_.Memory(), &s.record_space_);
  MetadataPager pager(*next, s.options_.page_limit_, &delta);
  auto tree = TreeFor(&pager);
  for (const auto &mutation : updates) {
    auto key = EncodeKey(mutation.key_);
    std::vector<RID> old;
    if (tree.GetValue(key, &old)) {
      if (mutation.value_ && OverwriteInline(&pager, old.front(), *mutation.value_)) continue;
      tree.Remove(key);
      RemoveValue(&pager, old.front());
    }
    if (mutation.value_) {
      auto rid = InsertValue(&pager, *mutation.value_);
      Require(tree.Insert(key, rid), "metadata key unexpectedly remained after replacement");
    }
  }
  return s.Publish(base.version_.get(), next, &pager, payloads);
}
auto DecodeMetadataPayload(const JournalPayloadRead &read) -> std::vector<std::byte> {
  auto bytes = read.Bytes();
  ByteReader tag(bytes);
  Require(tag.ReadU32() == PAYLOAD_RECORD, "payload reference points to a metadata page record");
  bytes.erase(bytes.begin(), bytes.begin() + 4);
  return bytes;
}
auto MetadataSnapshot::Payload(const MetadataKey &key) const -> std::optional<JournalPayload> {
  MetadataCache::Call call(*version_->cache_);
  const auto found = version_->payloads_.find(PayloadIdentity(key));
  return found == version_->payloads_.end() ? std::nullopt : std::optional<JournalPayload>(found->second);
}
auto MetadataSnapshot::PayloadSummary() const -> MetadataPayloadSummary {
  return {version_->payloads_.size(), version_->payload_bytes_};
}
auto MetadataEngine::ReadPayload(const JournalPayload &payload, IOReadBudget &budget,
                                 std::function<void(const IOBatchResult &)> complete, std::function<void()> ready)
    -> JournalPayloadRead {
  return impl_->journal_.ReadPayload(payload, budget, std::move(complete), std::move(ready));
}
auto MetadataEngine::CacheStatus() const -> MetadataCacheStatus { return impl_->cache_->Status(); }
auto MetadataEngine::Writeback(size_t max_pages) -> MetadataWritebackResult {
  ProgressWork progress(true);
  if (max_pages == 0) {
    throw std::invalid_argument("metadata writeback limit must be positive");
  }
  auto &s = *impl_;
  std::unique_lock<std::mutex> writeback(s.writeback_mutex_, std::try_to_lock);
  if (!writeback.owns_lock()) {
    throw MetadataCommitBusy("metadata writeback is already active");
  }
  std::shared_ptr<const MetadataVersion> view;
  {
    std::lock_guard<std::mutex> lock(s.view_mutex_);
    if (!s.ready_) {
      throw MetadataError(MetadataErrorCode::NotReady, "metadata engine is not ready");
    }
    view = s.published_;
  }
  return s.page_writer_.Write(std::move(view), max_pages);
}
auto MetadataEngine::ScrubStep() -> bool {
  auto &s = *impl_;
  std::unique_lock writer(s.writer_mutex_, std::try_to_lock);
  if (!writer.owns_lock()) throw MetadataCommitBusy("metadata scrub yields to commit");
  std::unique_lock writeback(s.writeback_mutex_, std::try_to_lock);
  if (!writeback.owns_lock()) throw MetadataCommitBusy("metadata scrub yields to writeback");
  std::shared_ptr<const MetadataVersion> view;
  {
    std::lock_guard lock(s.view_mutex_);
    if (!s.ready_) throw MetadataError(MetadataErrorCode::NotReady, "metadata scrub requires ready engine");
    view = s.published_;
  }
  if (s.scrub_pages_) {
    if (!s.page_writer_.Scrub(view)) return false;
    s.scrub_pages_ = false;
    return true;
  }
  if (s.scrub_journal_) {
    if (!s.scrub_journal_->WaitFor(std::chrono::milliseconds(0))) return false;
    s.scrub_journal_->Verify();
    s.scrub_journal_.reset();
    s.scrub_pages_ = true;
    return true;
  }
  try {
    s.scrub_journal_ = s.journal_.ScrubNext(&s.scrub_journal_cursor_, s.lsn_);
  } catch (const JournalError &e) {
    if (e.Code() == JournalErrorCode::ResourceUnavailable) throw MetadataCommitBusy("Journal scrub credits held");
    throw;
  }
  if (!s.scrub_journal_) {
    s.scrub_pages_ = true;
    return true;
  }
  return false;
}
auto MetadataEngine::Checkpoint(size_t max_pages) -> MetadataCheckpointResult {
  ProgressWork progress(true);
  if (max_pages == 0) {
    throw std::invalid_argument("metadata checkpoint page limit must be positive");
  }
  auto &s = *impl_;
  std::unique_lock<std::mutex> writer(s.writer_mutex_);
  {
    std::lock_guard<std::mutex> view(s.view_mutex_);
    if (!s.ready_) {
      throw MetadataError(MetadataErrorCode::NotReady, "metadata engine is not ready");
    }
    if (s.checkpointing_) {
      throw MetadataCommitBusy("metadata checkpoint is already active");
    }
  }
  if (s.lsn_ == s.checkpoint_lsn_ && s.checkpoint_lsn_ != 0)
    return {MetadataCheckpointOutcome::Durable, nullptr};
  // Drain an admitted F09 batch before fixing the checkpoint. It never needs
  // writer_mutex_. Close uses this same lock order.
  std::unique_lock<std::mutex> writeback(s.writeback_mutex_);
  std::shared_ptr<const MetadataVersion> version;
  {
    std::lock_guard<std::mutex> view(s.view_mutex_);
    version = s.published_;
    s.checkpointing_ = true;
  }
  struct ReleaseGate {
    Impl &s_;
    ~ReleaseGate() {
      std::lock_guard<std::mutex> view(s_.view_mutex_);
      s_.checkpointing_ = false;
    }
  } release{s};
  const auto covered = s.lsn_;
  writer.unlock();
  JournalRecords records{
      EncodeHeader({CHECKPOINT, covered, static_cast<uint32_t>(version->pages_.size()), 0}, s.options_)};
  for (;;) {
    const auto written = s.page_writer_.Write(version, max_pages);
    if (written.outcome_ == MetadataWritebackOutcome::Failed) {
      s.cache_->LatchError(written.error_);
      return {MetadataCheckpointOutcome::NotPublished, written.error_};
    }
    if (written.outcome_ == MetadataWritebackOutcome::Clean) {
      break;
    }
  }
  auto submission = s.journal_.AppendCheckpoint(records);
  CheckMetadataJournalAdmission(submission.admission_);
  submission.ticket_->Wait();
  const auto result = submission.ticket_->Result();
  if (result.outcome_ != JournalOutcome::Durable) {
    s.cache_->LatchError(result.error_);
    std::lock_guard<std::mutex> view(s.view_mutex_);
    s.ready_ = false;
    return {MetadataCheckpointOutcome::NotPublished, result.error_};
  }
  try {
    s.bootstrap_.PublishMetadataCheckpoint(s.journal_.CheckpointRef(result.begin_));
    s.journal_.RetireBefore(result.begin_);
  } catch (...) {
    const auto err = std::current_exception();
    s.cache_->LatchError(err);
    std::lock_guard<std::mutex> view(s.view_mutex_);
    s.ready_ = false;
    return {MetadataCheckpointOutcome::Indeterminate, err};
  }
  // No subsequent Commit can run before this cycle is installed.
  s.checkpoint_lsn_ = covered;
  return {MetadataCheckpointOutcome::Durable, nullptr};
}

auto MetadataEngine::RecordedError() const -> std::exception_ptr {
  return impl_ && impl_->cache_ ? impl_->cache_->RecordedError() : nullptr;
}

auto MetadataEngine::DataRegionInfo() const -> RegionInfo {
  return impl_->regions_.Describe(impl_->regions_.Region(RegionKind::Data));
}

void MetadataEngine::Close() {
  if (!impl_) {
    return;
  }
  std::lock_guard<std::mutex> writer(impl_->writer_mutex_);
  std::lock_guard<std::mutex> writeback(impl_->writeback_mutex_);
  {
    std::lock_guard<std::mutex> view(impl_->view_mutex_);
    impl_->ready_ = false;
  }
  impl_->cache_->Close();
  impl_->journal_.Close();
  impl_->record_space_.Clear();
  impl_->started_ = true;
}
}  // namespace bustub
