//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// framed_socket_test.cpp
//
//===----------------------------------------------------------------------===//

#include "common/framed_socket.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "distributed/client_protocol.h"
#include "distributed/node.h"
#include "gtest/gtest.h"
#include "storage/disk/resource_budget.h"

namespace bustub {
namespace {

auto MakeSocketPair() -> std::pair<int, int> {
  int fds[2]{-1, -1};
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
    throw std::runtime_error("socketpair failed");
  }
  return {fds[0], fds[1]};
}

void SendAllBlocking(int fd, const std::byte *data, size_t len) {
  size_t off = 0;
  while (off < len) {
    const ssize_t n = send(fd, data + off, len - off, MSG_NOSIGNAL);
    if (n > 0) {
      off += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      throw std::runtime_error("send failed in test");
    }
  }
}

void SendAllBlocking(int fd, const std::vector<std::byte> &bytes) { SendAllBlocking(fd, bytes.data(), bytes.size()); }

auto ConnectTcp(const TcpEndpoint &ep) -> int {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) throw std::runtime_error("socket failed");
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(ep.port_);
  if (inet_pton(AF_INET, ep.host_.c_str(), &addr.sin_addr) != 1) {
    close(fd);
    throw std::runtime_error("inet_pton failed");
  }
  if (connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
    close(fd);
    throw std::runtime_error("connect failed");
  }
  return fd;
}

auto RecvResponseFrame(int fd, int timeout_ms) -> std::optional<ClientResponseV1> {
  std::vector<std::byte> buf;
  size_t expected = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
    pollfd pfd{fd, POLLIN, 0};
    const int pr = poll(&pfd, 1, static_cast<int>(std::max<int64_t>(1, remaining)));
    if (pr < 0 && errno == EINTR) continue;
    if (pr <= 0) return std::nullopt;
    std::byte tmp[4096];
    const ssize_t n = recv(fd, tmp, sizeof(tmp), 0);
    if (n <= 0) return std::nullopt;
    buf.insert(buf.end(), tmp, tmp + n);
    if (expected == 0 && buf.size() >= ClientProtocolCodec::FRAME_PREFIX_BYTES) {
      const auto payload = ClientProtocolCodec::PayloadSizeFromPrefix(
          ByteView{buf.data(), ClientProtocolCodec::FRAME_PREFIX_BYTES});
      expected = ClientProtocolCodec::FRAME_PREFIX_BYTES + payload + sizeof(uint32_t);
    }
    if (expected != 0 && buf.size() >= expected) {
      return ClientProtocolCodec::DecodeResponse(ByteView{buf.data(), expected});
    }
  }
  return std::nullopt;
}

auto WaitForPeerClose(int fd, int timeout_ms) -> bool {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
    pollfd pfd{fd, POLLIN | POLLHUP | POLLERR, 0};
    const int pr = poll(&pfd, 1, static_cast<int>(std::max<int64_t>(1, remaining)));
    if (pr < 0 && errno == EINTR) continue;
    if (pr <= 0) return false;
    std::byte tmp[16];
    const ssize_t n = recv(fd, tmp, sizeof(tmp), MSG_DONTWAIT);
    if (n == 0) return true;
    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) return true;
  }
  return false;
}

struct TempDir {
  std::filesystem::path path_;
  explicit TempDir(const std::string &tag)
      : path_(std::filesystem::temp_directory_path() /
              ("bustub_framed_test_" + tag + "_" + std::to_string(getpid()) + "_" +
               std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()))) {
    std::filesystem::create_directories(path_);
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
};

auto MakeNodeConfig(const std::filesystem::path &dir, uint64_t client_timeout_ms, uint64_t idle_timeout_ms)
    -> DistributedNodeConfig {
  DistributedNodeConfig cfg;
  cfg.node_id_ = 1;
  cfg.group_id_ = "p1-network-test";
  cfg.data_directory_ = dir;
  cfg.raft_listen_ = {"127.0.0.1", 0};
  cfg.client_listen_ = {"127.0.0.1", 0};
  cfg.peers_ = {{2, {{"127.0.0.1", 21002}, {"127.0.0.1", 31002}}},
                {3, {{"127.0.0.1", 21003}, {"127.0.0.1", 31003}}}};
  cfg.client_timeout_ms_ = client_timeout_ms;
  cfg.client_idle_timeout_ms_ = idle_timeout_ms;
  return cfg;
}

}  // namespace

TEST(FramedSocketTest, CoalescedBurstZeroAllocReuse) {
  auto [srv_fd, cli_fd] = MakeSocketPair();
  auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{16U * 1024U * 1024U, 65536, 1024U * 1024U});
  auto account = ResourceAccount::Create(budget);
  FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
  const size_t initial_cap = sock.BufferCapacity();
  ASSERT_EQ(initial_cap, FramedSocket::kBaseBufferBytes);

  std::vector<std::byte> burst;
  constexpr size_t kFrames = 64;
  for (size_t i = 1; i <= kFrames; ++i) {
    const auto frame = ClientProtocolCodec::EncodeRequest(
        ClientReadRequestV1{i, ClientReadConsistency::STALE, "SELECT " + std::to_string(i) + ";"});
    burst.insert(burst.end(), frame.begin(), frame.end());
  }
  SendAllBlocking(cli_fd, burst);

  size_t buffered_hits = 0;
  for (size_t i = 1; i <= kFrames; ++i) {
    if (i > 1 && sock.HasBufferedInput()) ++buffered_hits;
    const auto res = sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4);
    ASSERT_EQ(res, FramedSocket::Result::Ready) << "frame=" << i;
    const auto req = ClientProtocolCodec::DecodeRequest(sock.Input());
    auto charge = sock.Consume();
    ASSERT_TRUE(std::holds_alternative<ClientReadRequestV1>(req));
    const auto &read = std::get<ClientReadRequestV1>(req);
    EXPECT_EQ(read.request_id_, i);
    EXPECT_EQ(read.sql_, "SELECT " + std::to_string(i) + ";");
    EXPECT_LE(sock.BufferCapacity(), FramedSocket::kMaxRetainedBufferBytes);
  }
  EXPECT_GT(buffered_hits, 0U);
  EXPECT_FALSE(sock.HasBufferedInput());
  EXPECT_FALSE(sock.Partial());
  EXPECT_EQ(sock.BufferCapacity(), initial_cap);
  close(cli_fd);
}

TEST(FramedSocketTest, ByteByByteTrickleAndArbitraryChunkSplits) {
  auto [srv_fd, cli_fd] = MakeSocketPair();
  auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{16U * 1024U * 1024U, 65536, 1024U * 1024U});
  auto account = ResourceAccount::Create(budget);
  FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);

  std::vector<std::pair<uint64_t, std::string>> expected;
  std::vector<std::byte> stream;
  // Cover tiny frames, exact header boundaries, and frames exceeding 8 KiB base buffer.
  const std::vector<size_t> sql_lens = {10, 15, 16, 17, 64, 512, 4096, 8192, 10000, 128, 32};
  uint64_t id = 1;
  for (size_t round = 0; round < 3; ++round) {
    for (size_t len : sql_lens) {
      std::string sql = "SELECT '";
      sql.append(len, static_cast<char>('a' + (id % 26)));
      sql += "';";
      const auto frame = ClientProtocolCodec::EncodeRequest(
          ClientWriteRequestV1{7, id, sql, true, id - 1});
      stream.insert(stream.end(), frame.begin(), frame.end());
      expected.emplace_back(id, std::move(sql));
      ++id;
    }
  }

  // Feed stream from a writer thread with 1-byte trickles at the start, then pseudo-random chunk sizes.
  std::thread writer([&] {
    size_t pos = 0;
    // First 64 bytes sent 1 byte at a time (splits magic, version, length, payload, CRC).
    while (pos < std::min<size_t>(64, stream.size())) {
      SendAllBlocking(cli_fd, stream.data() + pos, 1);
      ++pos;
    }
    std::mt19937 rng(20261226);
    while (pos < stream.size()) {
      const size_t chunk = std::min<size_t>(1 + (rng() % 53), stream.size() - pos);
      SendAllBlocking(cli_fd, stream.data() + pos, chunk);
      pos += chunk;
    }
  });

  for (size_t i = 0; i < expected.size(); ++i) {
    FramedSocket::Result res = FramedSocket::Result::Waiting;
    while (res == FramedSocket::Result::Waiting) {
      res = sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4);
      if (res == FramedSocket::Result::Waiting) {
        pollfd pfd{sock.Fd(), POLLIN, 0};
        poll(&pfd, 1, 50);
      }
    }
    ASSERT_EQ(res, FramedSocket::Result::Ready) << "idx=" << i;
    const auto req = ClientProtocolCodec::DecodeRequest(sock.Input());
    auto charge = sock.Consume();
    ASSERT_TRUE(std::holds_alternative<ClientWriteRequestV1>(req));
    const auto &w = std::get<ClientWriteRequestV1>(req);
    EXPECT_EQ(w.request_id_, expected[i].first);
    EXPECT_EQ(w.sql_, expected[i].second);
  }
  writer.join();
  EXPECT_FALSE(sock.HasBufferedInput());
  close(cli_fd);
}

TEST(FramedSocketTest, OversizedFrameFairnessAndShrinkBackWithCoalescedFollower) {
  auto [srv_fd, cli_fd] = MakeSocketPair();
  auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{32U * 1024U * 1024U, 65536, 1024U * 1024U});
  auto account = ResourceAccount::Create(budget);
  FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);

  std::string big_sql = "SELECT '";
  big_sql.append(512U * 1024U, 'Z');
  big_sql += "';";
  const auto big_frame =
      ClientProtocolCodec::EncodeRequest(ClientReadRequestV1{100, ClientReadConsistency::LINEARIZABLE, big_sql});
  const auto small_frame = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{101, false});

  std::vector<std::byte> combined;
  combined.insert(combined.end(), big_frame.begin(), big_frame.end());
  combined.insert(combined.end(), small_frame.begin(), small_frame.end());

  std::thread writer([&] { SendAllBlocking(cli_fd, combined); });

  // Wait until some bytes arrive, then verify first turn respects 256 KiB per-turn cap.
  {
    pollfd pfd{sock.Fd(), POLLIN, 0};
    ASSERT_GT(poll(&pfd, 1, 1000), 0);
  }
  size_t turns = 0;
  FramedSocket::Result res = FramedSocket::Result::Waiting;
  while (res == FramedSocket::Result::Waiting) {
    ++turns;
    res = sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4);
    if (res == FramedSocket::Result::Waiting) {
      pollfd pfd{sock.Fd(), POLLIN, 0};
      poll(&pfd, 1, 50);
    }
  }
  ASSERT_EQ(res, FramedSocket::Result::Ready);
  EXPECT_GE(turns, 2U);  // 512 KiB frame must take >= 2 poll turns under 256 KiB cap.
  EXPECT_GT(sock.BufferCapacity(), FramedSocket::kMaxRetainedBufferBytes);
  {
    const auto req = ClientProtocolCodec::DecodeRequest(sock.Input());
    auto charge = sock.Consume();
    ASSERT_TRUE(std::holds_alternative<ClientReadRequestV1>(req));
    EXPECT_EQ(std::get<ClientReadRequestV1>(req).sql_.size(), big_sql.size());
  }
  // Buffer MUST immediately shrink back to kBaseBufferBytes after oversized Consume(),
  // even if bytes of the coalesced small follower frame were already buffered.
  EXPECT_LE(sock.BufferCapacity(), FramedSocket::kMaxRetainedBufferBytes);

  // Follower frame must still be intact and decodable.
  res = FramedSocket::Result::Waiting;
  while (res == FramedSocket::Result::Waiting) {
    res = sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4);
    if (res == FramedSocket::Result::Waiting) {
      pollfd pfd{sock.Fd(), POLLIN, 0};
      poll(&pfd, 1, 50);
    }
  }
  ASSERT_EQ(res, FramedSocket::Result::Ready);
  const auto req2 = ClientProtocolCodec::DecodeRequest(sock.Input());
  auto charge2 = sock.Consume();
  ASSERT_TRUE(std::holds_alternative<ClientStatusRequestV1>(req2));
  EXPECT_EQ(std::get<ClientStatusRequestV1>(req2).request_id_, 101U);

  writer.join();
  close(cli_fd);
}

TEST(FramedSocketTest, MalformedHeadersOverflowBudgetRejectionAndCompleteBeforeEof) {
  // 1. Bad magic throws before growing buffer beyond base+extra.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{4U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
    std::vector<std::byte> garbage(32, std::byte{0xFF});
    SendAllBlocking(cli_fd, garbage);
    EXPECT_THROW(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), std::runtime_error);
    EXPECT_LE(sock.BufferCapacity(), FramedSocket::kBaseBufferBytes + FramedSocket::kReadvExtraBytes);
    close(cli_fd);
  }

  // 2. Integer overflow in payload size callback returns Closed safely without allocating.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{4U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, 16, account);
    std::vector<std::byte> header(16, std::byte{0x01});
    SendAllBlocking(cli_fd, header);
    auto huge_size = [](ByteView) -> size_t { return std::numeric_limits<size_t>::max(); };
    EXPECT_EQ(sock.Receive(huge_size, 4), FramedSocket::Result::Closed);
    EXPECT_EQ(sock.BufferCapacity(), FramedSocket::kBaseBufferBytes);
    close(cli_fd);
  }

  // 3a. Frame exceeding total ordinary memory capacity throws std::invalid_argument without allocating.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{65536, 4096, 16384});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
    std::string sql = "SELECT '" + std::string(16384, 'A') + "';";
    const auto frame =
        ClientProtocolCodec::EncodeRequest(ClientReadRequestV1{1, ClientReadConsistency::STALE, sql});
    SendAllBlocking(cli_fd, frame);
    EXPECT_THROW(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), std::invalid_argument);
    EXPECT_LE(sock.BufferCapacity(), FramedSocket::kBaseBufferBytes + FramedSocket::kReadvExtraBytes);
    close(cli_fd);
  }

  // 3b. Frame fitting total capacity while budget is held by another account returns Closed without leaking.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{256U * 1024U, 4096, 32U * 1024U});
    auto holder_account = ResourceAccount::Create(budget);
    ASSERT_TRUE(holder_account->Reserve(200U * 1024U, false));
    ResourceCharge held(holder_account, 200U * 1024U, false);
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
    std::string sql = "SELECT '" + std::string(12000, 'B') + "';";
    const auto frame =
        ClientProtocolCodec::EncodeRequest(ClientReadRequestV1{2, ClientReadConsistency::STALE, sql});
    SendAllBlocking(cli_fd, frame);
    EXPECT_EQ(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), FramedSocket::Result::Closed);
    close(cli_fd);
  }

  // 4. Complete frame immediately followed by peer EOF delivers frame first, then Closed.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{4U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
    const auto frame = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{77, false});
    SendAllBlocking(cli_fd, frame);
    shutdown(cli_fd, SHUT_WR);
    ASSERT_EQ(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), FramedSocket::Result::Ready);
    const auto req = ClientProtocolCodec::DecodeRequest(sock.Input());
    auto charge = sock.Consume();
    ASSERT_TRUE(std::holds_alternative<ClientStatusRequestV1>(req));
    EXPECT_EQ(std::get<ClientStatusRequestV1>(req).request_id_, 77U);
    EXPECT_EQ(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), FramedSocket::Result::Closed);
    close(cli_fd);
  }

  // 5. Truncated frame followed by peer EOF returns Closed.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{4U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, ClientProtocolCodec::FRAME_PREFIX_BYTES, account);
    auto frame = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{88, false});
    frame.resize(frame.size() - 3);  // Truncate CRC.
    SendAllBlocking(cli_fd, frame);
    shutdown(cli_fd, SHUT_WR);
    EXPECT_EQ(sock.Receive(ClientProtocolCodec::PayloadSizeFromPrefix, 4), FramedSocket::Result::Closed);
    close(cli_fd);
  }
}

TEST(FramedSocketTest, SendLargeAndPeerCloseNoSigpipe) {
  // 1. Large send delivers all bytes cleanly across multiple turns.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{8U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, 16, account);
    std::vector<std::byte> payload(400U * 1024U);
    for (size_t i = 0; i < payload.size(); ++i) payload[i] = static_cast<std::byte>(i & 0xFFU);
    const auto copy = payload;
    ASSERT_TRUE(account->Reserve(payload.capacity(), false));
    ResourceCharge charge(account, payload.capacity(), false);
    sock.Reply(std::move(payload), std::move(charge));

    std::vector<std::byte> received;
    received.reserve(copy.size());
    std::thread reader([&] {
      std::byte tmp[8192];
      while (received.size() < copy.size()) {
        const ssize_t n = recv(cli_fd, tmp, sizeof(tmp), 0);
        if (n <= 0) break;
        received.insert(received.end(), tmp, tmp + n);
      }
    });
    size_t send_turns = 0;
    while (sock.HasOutput()) {
      ++send_turns;
      const auto r = sock.Send();
      ASSERT_NE(r, FramedSocket::Result::Closed);
      if (r == FramedSocket::Result::Waiting) {
        pollfd pfd{sock.Fd(), POLLOUT, 0};
        poll(&pfd, 1, 50);
      }
    }
    reader.join();
    EXPECT_GE(send_turns, 2U);
    EXPECT_EQ(received, copy);
    close(cli_fd);
  }

  // 2. Peer close before Send returns Closed without triggering SIGPIPE.
  {
    auto [srv_fd, cli_fd] = MakeSocketPair();
    close(cli_fd);
    auto budget = std::make_shared<ResourceBudget>(ResourceBudgetOptions{4U * 1024U * 1024U, 65536, 512U * 1024U});
    auto account = ResourceAccount::Create(budget);
    FramedSocket sock(srv_fd, 16, account);
    std::vector<std::byte> payload(1024, std::byte{0x42});
    sock.Reply(std::move(payload), {});
    EXPECT_EQ(sock.Send(), FramedSocket::Result::Closed);
  }
}

TEST(FramedSocketTest, ClientLoopIdleZombieExhaustionRecoveryAndKeepAlive) {
  TempDir dir("idle_dos");
  auto node = DistributedNode::Open(MakeNodeConfig(dir.path_, 1000, 180));
  node->Start();
  const auto ep = node->ClientEndpoint();

  // 1. Open 128 completely idle zombie connections (0 bytes sent) to saturate the 128-slot cap.
  std::vector<int> zombies;
  zombies.reserve(128);
  for (size_t i = 0; i < 128; ++i) {
    zombies.push_back(ConnectTcp(ep));
  }
  // Wait briefly for ClientLoop to accept all 128 sockets, then verify 129th gets closed while zombies are fresh.
  std::this_thread::sleep_for(std::chrono::milliseconds(40));
  const int overflow_fd = ConnectTcp(ep);
  EXPECT_TRUE(WaitForPeerClose(overflow_fd, 120));
  close(overflow_fd);

  // 2. Wait past client_idle_timeout_ms_ (180 ms) WITHOUT closing zombie sockets on client side.
  // Server must evict all 128 idle connections on its own.
  std::this_thread::sleep_for(std::chrono::milliseconds(260));
  EXPECT_TRUE(WaitForPeerClose(zombies.front(), 200));
  EXPECT_TRUE(WaitForPeerClose(zombies.back(), 200));

  // 3. A fresh legitimate client must now connect and succeed on the same node,
  // AND stay alive across > 2x idle_timeout_ms_ while sending periodic STATUS requests.
  const int active_fd = ConnectTcp(ep);
  for (uint64_t req_id = 1; req_id <= 6; ++req_id) {
    const auto frame = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{req_id, false});
    SendAllBlocking(active_fd, frame);
    const auto resp = RecvResponseFrame(active_fd, 1000);
    ASSERT_TRUE(resp.has_value()) << "active keep-alive request failed at req_id=" << req_id;
    EXPECT_EQ(resp->request_id_, req_id);
    EXPECT_EQ(resp->status_, ClientResponseStatus::OK);
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
  }

  close(active_fd);
  for (int fd : zombies) close(fd);
  EXPECT_FALSE(node->HasFatalError());
  node->Stop();
}

TEST(FramedSocketTest, ClientLoopSlowlorisPartialFrameTimeout) {
  TempDir dir("slowloris");
  // Short partial-frame timeout (200 ms), long idle timeout (5000 ms).
  auto node = DistributedNode::Open(MakeNodeConfig(dir.path_, 200, 5000));
  node->Start();
  const auto ep = node->ClientEndpoint();

  const int fd = ConnectTcp(ep);
  const auto full_frame = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{1, false});
  ASSERT_GE(full_frame.size(), 16U);

  // Drip 1 byte every 50 ms — tries to refresh last_active_ without ever completing the frame.
  bool disconnected = false;
  for (size_t i = 0; i < 12; ++i) {
    const ssize_t n = send(fd, full_frame.data() + i, 1, MSG_NOSIGNAL);
    if (n <= 0) {
      disconnected = true;
      break;
    }
    if (WaitForPeerClose(fd, 55)) {
      disconnected = true;
      break;
    }
  }
  EXPECT_TRUE(disconnected);
  close(fd);
  EXPECT_FALSE(node->HasFatalError());
  node->Stop();
}

}  // namespace bustub
