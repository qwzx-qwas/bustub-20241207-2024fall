//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// external_merge_sort_test.cpp
//
//===----------------------------------------------------------------------===//

#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "binder/bound_order_by.h"
#include "catalog/column.h"
#include "catalog/schema.h"
#include "common/exception.h"
#include "distributed/command.h"
#include "distributed/raft_state_machine.h"
#include "distributed/request_fingerprint.h"
#include "distributed/sql_request_error.h"
#include "execution/executor_context.h"
#include "execution/executors/abstract_executor.h"
#include "execution/executors/external_merge_sort_executor.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/plans/abstract_plan.h"
#include "execution/plans/sort_plan.h"
#include "gtest/gtest.h"
#include "recovery/durable_storage.h"
#include "recovery/node_directory.h"
#include "storage/table/tuple.h"
#include "type/type_id.h"
#include "type/value_factory.h"

namespace bustub {
namespace {

class VectorScanExecutor : public AbstractExecutor {
 public:
  VectorScanExecutor(ExecutorContext *ctx, Schema schema, std::vector<Tuple> rows)
      : AbstractExecutor(ctx), schema_(std::move(schema)), rows_(std::move(rows)) {}

  void Init() override { idx_ = 0; }

  auto Next(Tuple *tuple, RID *rid) -> bool override {
    if (idx_ >= rows_.size()) {
      return false;
    }
    *tuple = rows_[idx_++];
    *rid = tuple->GetRid();
    return true;
  }

  auto GetOutputSchema() const -> const Schema & override { return schema_; }

 private:
  Schema schema_;
  std::vector<Tuple> rows_;
  size_t idx_{0};
};

class DummyChildPlanNode : public AbstractPlanNode {
 public:
  explicit DummyChildPlanNode(SchemaRef schema) : AbstractPlanNode(std::move(schema), {}) {}
  auto GetType() const -> PlanType override { return PlanType::MockScan; }
  BUSTUB_PLAN_NODE_CLONE_WITH_CHILDREN(DummyChildPlanNode);
};

struct TempDirGuard {
  std::filesystem::path path_;
  explicit TempDirGuard(const std::string &prefix) {
    const auto base = std::filesystem::temp_directory_path();
    path_ = base / (prefix + "_" + std::to_string(::getpid()) + "_" +
                    std::to_string(std::random_device{}()));
    std::filesystem::create_directories(path_);
  }
  ~TempDirGuard() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
};

auto CountOpenFds() -> size_t {
  size_t count = 0;
  std::error_code ec;
  for (const auto &entry : std::filesystem::directory_iterator("/proc/self/fd", ec)) {
    (void)entry;
    ++count;
  }
  return count;
}

auto CountFilesInDir(const std::filesystem::path &dir) -> size_t {
  size_t count = 0;
  std::error_code ec;
  for (const auto &entry : std::filesystem::directory_iterator(dir, ec)) {
    (void)entry;
    ++count;
  }
  return count;
}

auto MakeTestSchema() -> Schema {
  return Schema({Column("k1", TypeId::INTEGER), Column("k2", TypeId::INTEGER), Column("payload", TypeId::VARCHAR, 8192)});
}

auto MakeTestRow(const Schema &schema, int32_t k1, int32_t k2, const std::string &payload) -> Tuple {
  std::vector<Value> vals;
  vals.push_back(ValueFactory::GetIntegerValue(k1));
  vals.push_back(ValueFactory::GetIntegerValue(k2));
  vals.push_back(ValueFactory::GetVarcharValue(payload));
  return Tuple(vals, &schema);
}

auto MakeSortPlan(const Schema &schema) -> std::unique_ptr<SortPlanNode> {
  auto schema_ref = std::make_shared<const Schema>(schema);
  auto child_plan = std::make_shared<DummyChildPlanNode>(schema_ref);
  std::vector<OrderBy> order_bys;
  order_bys.emplace_back(OrderByType::ASC, std::make_shared<ColumnValueExpression>(0, 0, Column("k1", TypeId::INTEGER)));
  order_bys.emplace_back(OrderByType::DESC,
                         std::make_shared<ColumnValueExpression>(0, 1, Column("k2", TypeId::INTEGER)));
  return std::make_unique<SortPlanNode>(schema_ref, child_plan, std::move(order_bys));
}

struct ExpectedKey {
  int32_t k1_;
  int32_t k2_;
  std::string payload_;
};

auto SortExpected(std::vector<ExpectedKey> rows) -> std::vector<ExpectedKey> {
  std::sort(rows.begin(), rows.end(), [](const ExpectedKey &a, const ExpectedKey &b) {
    if (a.k1_ != b.k1_) return a.k1_ < b.k1_;
    if (a.k2_ != b.k2_) return a.k2_ > b.k2_;
    return false;
  });
  return rows;
}

}  // namespace

TEST(ExternalMergeSortTest, ZeroBpmAllocationInMemoryAndSpillCorrectness) {
  TempDirGuard tmp("bustub_sort_zero_bpm");
  const Schema schema = MakeTestSchema();
  auto plan = MakeSortPlan(schema);

  std::mt19937 rng(42);
  std::vector<Tuple> input;
  std::vector<ExpectedKey> expected;
  input.reserve(2500);
  expected.reserve(2500);
  for (int i = 0; i < 2500; ++i) {
    const int32_t k1 = static_cast<int32_t>(rng() % 200);
    const int32_t k2 = static_cast<int32_t>(rng() % 500);
    std::string payload(static_cast<size_t>(16 + (rng() % 120)), static_cast<char>('a' + (i % 26)));
    input.push_back(MakeTestRow(schema, k1, k2, payload));
    expected.push_back({k1, k2, std::move(payload)});
  }
  expected = SortExpected(std::move(expected));

  // Passing bpm = nullptr mathematically proves ExternalMergeSortExecutor never touches BufferPoolManager.
  for (const size_t budget : {size_t{8UL * 1024 * 1024}, size_t{64UL * 1024}}) {
    SCOPED_TRACE(budget);
    ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
    ctx.SetSortOptions({tmp.path_, budget, 64ULL * 1024 * 1024});
    auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
    ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
    exec.Init();
    if (budget == 8UL * 1024 * 1024) {
      EXPECT_EQ(exec.InitialRunCount(), 0U);
      EXPECT_EQ(exec.PeakSpillBytes(), 0U);
    } else {
      EXPECT_GT(exec.InitialRunCount(), 1U);
      EXPECT_GT(exec.PeakSpillBytes(), 0U);
    }

    std::vector<Tuple> out;
    Tuple t;
    RID rid;
    while (exec.Next(&t, &rid)) {
      EXPECT_EQ(rid, RID{});
      out.push_back(std::move(t));
    }
    ASSERT_EQ(out.size(), expected.size());
    for (size_t i = 0; i < out.size(); ++i) {
      EXPECT_EQ(out[i].GetValue(&schema, 0).GetAs<int32_t>(), expected[i].k1_);
      EXPECT_EQ(out[i].GetValue(&schema, 1).GetAs<int32_t>(), expected[i].k2_);
    }
  }
  EXPECT_EQ(CountFilesInDir(tmp.path_), 0U);
}

TEST(ExternalMergeSortTest, Tiny4KiBBudgetMultiPassPingPongAndOversizedVarchar) {
  TempDirGuard tmp("bustub_sort_4kib");
  const Schema schema = MakeTestSchema();
  auto plan = MakeSortPlan(schema);

  std::mt19937 rng(1337);
  std::vector<Tuple> input;
  std::vector<ExpectedKey> expected;
  uint64_t total_serialized = 0;

  // Mix 300 normal tuples with 12 oversized 6 KiB VARCHAR tuples (> 4 KiB budget & > per-run read buffer).
  for (int i = 0; i < 312; ++i) {
    const int32_t k1 = static_cast<int32_t>(rng() % 5000);
    const int32_t k2 = i;
    std::string payload;
    if (i % 26 == 0) {
      payload.assign(6144, static_cast<char>('A' + (i % 26)));
      payload += "_" + std::to_string(i);
    } else {
      payload.assign(static_cast<size_t>(37 + (i % 91)), static_cast<char>('a' + (i % 26)));
    }
    Tuple row = MakeTestRow(schema, k1, k2, payload);
    total_serialized += sizeof(uint32_t) + row.GetLength();
    input.push_back(std::move(row));
    expected.push_back({k1, k2, std::move(payload)});
  }
  expected = SortExpected(std::move(expected));

  ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
  // 4 KiB budget forces >10 initial runs AND multi-pass 2-FD ping-pong merge with fan-in >= 2.
  ctx.SetSortOptions({tmp.path_, 4096, 64ULL * 1024 * 1024});
  auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
  ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
  exec.Init();

  EXPECT_GT(exec.InitialRunCount(), 10U);
  EXPECT_GE(exec.MergePassCount(), 1U);
  // 2-FD ping-pong must strictly bound peak spill bytes to <= 2 * total_serialized.
  EXPECT_LE(exec.PeakSpillBytes(), 2 * total_serialized);

  std::vector<Tuple> out;
  Tuple t;
  RID rid;
  while (exec.Next(&t, &rid)) {
    out.push_back(std::move(t));
  }
  ASSERT_EQ(out.size(), expected.size());
  for (size_t i = 0; i < out.size(); ++i) {
    EXPECT_EQ(out[i].GetValue(&schema, 0).GetAs<int32_t>(), expected[i].k1_);
    EXPECT_EQ(out[i].GetValue(&schema, 1).GetAs<int32_t>(), expected[i].k2_);
    EXPECT_EQ(out[i].GetValue(&schema, 2).ToString(), expected[i].payload_);
  }
  EXPECT_EQ(CountFilesInDir(tmp.path_), 0U);
}

TEST(ExternalMergeSortTest, EarlyLimitInitReentryAndExceptionLeaveZeroFdOrFileLeak) {
  TempDirGuard tmp("bustub_sort_fd_leak");
  const Schema schema = MakeTestSchema();
  auto plan = MakeSortPlan(schema);

  std::vector<Tuple> input;
  for (int i = 0; i < 400; ++i) {
    input.push_back(MakeTestRow(schema, 400 - i, i, std::string(100, 'x')));
  }

  const size_t fds_before = CountOpenFds();

  // 1. Early termination (LIMIT 5) + destructor cleanup.
  {
    ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
    ctx.SetSortOptions({tmp.path_, 4096, 64ULL * 1024 * 1024});
    auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
    ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
    exec.Init();
    EXPECT_GT(exec.InitialRunCount(), 2U);
    Tuple t;
    RID rid;
    for (int i = 0; i < 5; ++i) {
      ASSERT_TRUE(exec.Next(&t, &rid));
      EXPECT_EQ(t.GetValue(&schema, 0).GetAs<int32_t>(), i + 1);
    }
  }
  EXPECT_EQ(CountOpenFds(), fds_before);
  EXPECT_EQ(CountFilesInDir(tmp.path_), 0U);

  // 2. Repeated Init() re-entry must close prior FDs and produce clean identical output.
  {
    ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
    ctx.SetSortOptions({tmp.path_, 4096, 64ULL * 1024 * 1024});
    auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
    ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
    for (int round = 0; round < 3; ++round) {
      exec.Init();
      Tuple t;
      RID rid;
      int count = 0;
      while (exec.Next(&t, &rid)) {
        ++count;
        if (round == 0 && count == 5) {
          break;  // Simulate early stop before next Init().
        }
        EXPECT_EQ(t.GetValue(&schema, 0).GetAs<int32_t>(), count);
      }
      if (round > 0) {
        EXPECT_EQ(count, 400);
      }
    }
  }
  EXPECT_EQ(CountOpenFds(), fds_before);
  EXPECT_EQ(CountFilesInDir(tmp.path_), 0U);

  // 3. Mid-spill OUT_OF_RANGE exception must leave zero open FDs and zero files.
  {
    ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
    ctx.SetSortOptions({tmp.path_, 4096, 1024});
    auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
    ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
    try {
      exec.Init();
      FAIL() << "expected OUT_OF_RANGE on spill budget overflow";
    } catch (const Exception &e) {
      EXPECT_EQ(e.GetType(), ExceptionType::OUT_OF_RANGE);
      EXPECT_TRUE(IsSqlClientException(e));
    }
  }
  EXPECT_EQ(CountOpenFds(), fds_before);
  EXPECT_EQ(CountFilesInDir(tmp.path_), 0U);
}

TEST(ExternalMergeSortTest, IsolatesLogicalBudgetOverflowFromOsIoFailureAndRaftReadRejection) {
  TempDirGuard tmp("bustub_sort_errors");
  const Schema schema = MakeTestSchema();
  auto plan = MakeSortPlan(schema);

  std::vector<Tuple> input;
  for (int i = 0; i < 120; ++i) {
    input.push_back(MakeTestRow(schema, 120 - i, i, std::string(128, 'z')));
  }

  // 1. OS/IO error (regular file passed as temp_dir) must throw ExecutionException (NOT client exception).
  const auto bad_dir = tmp.path_ / "not_a_directory";
  {
    std::ofstream f(bad_dir);
    f << "block";
  }
  {
    ExecutorContext ctx(nullptr, nullptr, nullptr, nullptr, nullptr, false);
    ctx.SetSortOptions({bad_dir, 4096, 64ULL * 1024 * 1024});
    auto child = std::make_unique<VectorScanExecutor>(&ctx, schema, input);
    ExternalMergeSortExecutor<2> exec(&ctx, plan.get(), std::move(child));
    try {
      exec.Init();
      FAIL() << "expected ExecutionException on invalid temp_dir";
    } catch (const Exception &e) {
      EXPECT_EQ(e.GetType(), ExceptionType::EXECUTION);
      EXPECT_FALSE(IsSqlClientException(e));
    }
  }

  // 2. End-to-end BusTubRaftStateMachine: spill overflow throws SqlRequestError (client REJECTED, node stays healthy).
  TempDirGuard node_root("bustub_sort_raft_sm");
  auto durable = std::make_shared<PosixDurableStorage>();
  auto node_dir = NodeDirectory::Open(node_root.path_, durable);
  auto sm = BusTubRaftStateMachine::Open(node_dir.get(), durable, 64);

  auto apply_sql = [&](uint64_t idx, const std::string &sql) {
    auto batch = sm->PrepareSql(sql, 1, idx, ComputeWriteIntentFingerprintV1(sql));
    sm->ValidateProposal(batch);
    sm->Apply({1, idx, 1, EntryType::COMMAND_BATCH, CommandBatchCodec::Encode(batch)});
  };
  apply_sql(1, "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(256))");
  for (int i = 0; i < 80; ++i) {
    apply_sql(static_cast<uint64_t>(i + 2),
              "INSERT INTO t VALUES (" + std::to_string(80 - i) + ", '" + std::string(120, 'a') + "')");
  }

  // Tight spill budget -> ExecuteReadSql must translate OUT_OF_RANGE into SqlRequestError.
  // Sort by non-indexed column so the optimizer emits SortPlanNode (not OrderByIndexScan).
  sm->SetSortOptions({{}, 4096, 512});
  EXPECT_THROW((void)sm->ExecuteReadSql("SELECT id, v FROM t ORDER BY v DESC, id DESC", 81), SqlRequestError);

  // Restore healthy spill budget -> same node serves read sort cleanly with zero leftovers in <node_dir>/tmp.
  sm->SetSortOptions({{}, 4096, 64ULL * 1024 * 1024});
  const auto ok = sm->ExecuteReadSql("SELECT id, v FROM t ORDER BY v DESC, id DESC", 81);
  EXPECT_GE(ok.index_, 81U);
  EXPECT_FALSE(ok.payload_.empty());
  EXPECT_TRUE(std::filesystem::is_directory(node_dir->TempDirectory()));
  EXPECT_EQ(CountFilesInDir(node_dir->TempDirectory()), 0U);
}

}  // namespace bustub
