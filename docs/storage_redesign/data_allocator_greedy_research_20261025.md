# DataAllocator 贪心选择改进调研（尚未实施）

- 核查日期：2026-10-25（UTC）。
- 仓库：`/home/qwzx/projects/bustub-20241207-2024fall`。
- 基准：`main`，HEAD `ecd8eaac5e40cee506f20863f7aeb9eda33a9d71`，与前次核查一致。
- 修改前 `git status --porcelain=v1 --untracked-files=all` 为空。检查仓库及上级目录、文档路径和相关源码路径，未发现适用的 `AGENTS.md` 或 `.agents/skills`；仓库内查找也未发现 AGENTS.md。
- 范围：仅新增本调研文档。本文没有批准或实现候选池、top-K 回退、多粒度分配或新的布局目标；不修改算法、配置、测试，不提交、不推送。
- 证据口径：以下函数和行号均指上述 HEAD 的实际源码。反例、复杂度和保证条件是静态推演；本轮未编译，未运行单元、集成、性能、故障注入或昂贵测试。历史测试记录不当作本轮实测。

## 1. 问题与结论边界

当前 `DataAllocator::Impl::Reserve` 按地址遍历层级空闲摘要，优先寻找能独立满足请求的连续 run；找不到时，使用最早收集的至多 K 个片段，K 为 `max_extents_`。后来的较大 run 不会替换已经占满名额的早期小 run。

因此，“总空闲量足够、存在不超过 K 段的合法布局”不等于当前实现一定成功。要研究的是**如何在预算内减少这种选择造成的拒绝，并评估后续碎片与 IO 成本**，不是已经证明候选池一定更快、更优。

先区分三件事：

1. **空间事实**：具体哪些完整分配单位可用，由 committed/reserved/quarantine 位图共同决定。
2. **搜索完整性**：本次预算是否足够看到所需空间；有限扫描可能漏掉后方的大 run。
3. **布局选择**：看见的 run 中如何选至多 K 段，以及是否要保留大的连续空间供未来请求使用。

有界候选池只能改善第三项的一部分；无法消除第一项的真实容量不足，也无法无条件解决第二项。

## 2. 当前分配单位、对齐与碎片含义

### 2.1 4 KiB 是示例值，不是分配器默认常量

| 核查项 | 当前事实与源码 |
| --- | --- |
| 参数默认值 | [data_allocator.h](../../src/include/storage/disk/data_allocator.h) 16–24：`DataAllocatorOptions` 的字段没有默认初始化值；调用方必须提供完整参数，不能解释成内置 4096。 |
| CLI 配置 | [storage_config.cpp](../../tools/bustub-node/storage_config.cpp) `Fields::Take/Number` 35–48、`ReadStorageConfig` 120–126：`allocator.allocation_bytes` 是必填字段；缺失报错。 |
| 示例配置 | [node-storage.example.conf](node-storage.example.conf) 46–52：allocation_bytes=4096，bitmap_record_bytes=256，max_extents=256，max_search_nodes=1048576。只是示例，本轮没有核查某个正在运行节点的实际配置。 |
| 单位合法性 | [data_allocator.cpp](../../src/storage/disk/data_allocator.cpp) `Impl::Impl` 223–230：单位 U 非零、为 Data 区真实 offset_alignment 的整数倍、不超过区域大小；请求预算至少一个单位，各项预算为正。没有要求 U 必须为 4096 或 2 的幂。 |
| 可分配尾部 | 同文件 `AllocationContext` 42–65、`Validate` 110–124：单位数 N=floor(Data.size/U)，不足 U 的区域尾部不可分配。 |
| 请求舍入 | 同文件 `Reserve` 312–320：need=ceil(bytes/U)；舍入后的单位数仍须落在 max_request_bytes 预算内。 |
| 持久格式 | 同文件 `Descriptor` 163–170、`Create` 239–247、`Open` 257–268：B category=12 的描述记录持久化 magic、format、Data 区长度、U、bitmap_record_bytes；Open 作完整相等校验。修改 U 或记录粒度不能直接重新解释旧盘。 |

`BUSTUB_PAGE_SIZE=4096` 位于 [config.h](../../src/include/common/config.h) 38 行，属于 BusTub 页格式；MetadataBackend 使用这个页大小。DataAllocator 的 U、Journal 单位、设备 IO 对齐是不同概念，即使示例恰好相等也不能互相替代。

关于“当时为什么选 4 KiB”：当前源码可以证明配置、约束与格式行为，**不能证明用户选择 DataAllocator 单位的历史动机**。[F05 历史记录](f05_execution_20260923.md) 11–18 行说明 Metadata 页槽复用 BusTub 页大小，而且设备对齐不能统一假定为 4 KiB；这不是 DataAllocator 最小分配单位动机的直接证据。父线程补充的 2026-09-23 历史讨论也属于 Metadata 页组织，不据此猜测用户当时的分配器理由。

### 2.2 每一位、每个 run 和具体地址

[data_allocator.cpp](../../src/storage/disk/data_allocator.cpp) 的对应关系如下：

- 42–65、137–142：RAM 中有 `committed_`（C）、`reserved_`（R）、`quarantine_`（Q）三组 64-bit words。每组底层第 i 位表示 Data 区相对字节区间 `[i*U, (i+1)*U)` 的状态。
- `Free` 72–75：可用位为 `~(C | R | Q) & ValidMask`。不是模糊搜索，也不是“空闲字节计数减一”；越过 N 的尾部位被屏蔽。
- `Summary/Get/Set` 30–39、`Update` 76–90：上层每个条目用 **2 bit** 表示无空闲（0）、混合（1）、全空闲（2）；它不是一个对象，也不是一个空闲字节。底层摘要覆盖一个 64 单位 word，再按 64 路分层。摘要可重建，不单独持久化。
- `Reserve::visit/emit` 343–388：全空闲摘要可直接发出单位区间；混合叶子读取真实 free word，用位扫描枚举连续 1。相邻区间按单位地址合并，所以 run 可以跨 word/摘要边界。
- `Range` 29、`save_fragment` 336–341、`emit` 353–356：返回 extent 的 offset 和 size 都由整数单位乘 U 得到。此处 offset 是 **Data 区相对偏移**，不是裸设备绝对地址。
- `Validate` 110–134：提交/释放区间必须完整单位对齐、非空、不越界、不重叠、满足 extent 和字节预算。不存在合法的“半单位 free run”。

对象的逻辑长度或映射切片可以不是 U 的倍数，这不意味着分配位图需要表示半个位。[object_mapping.cpp](../../src/storage/disk/object_mapping.cpp) `ReplaceChanges` 58–105 会区分完整 allocation capacity 与实际映射长度；当前格式要求只有末段可有不足一个单位的 padding。[object_io.cpp](../../src/storage/disk/object_io.cpp) `Write` 517–540 按完整 reservation 写入，并将 padding 清零。

例如 U=4096、一个独立请求为 5000 字节，Reserve 要求 2 单位=8192 字节，差额 3192 字节属于本次分配的**内部浪费**，不会出现在 free bitmap 中。可用整单位被已占用/隔离/预留单位隔成多个 run，才是这里研究的**外部碎片**。候选布局能改变外部碎片分布，不能凭空回收一个已分配单位内部的尾部字节。小对象打包、页内空间管理或子分配器是另外的研究，不应和本次贪心修正合并。

### 2.3 如果以后采用多种分配粒度

当前每个 DataAllocator/context 只有一个 U，且已写入持久描述，并非已有多粒度功能。可研究的方向及代价应分开：

- **以共同最小单位 u 为底层，分配 1u、2u、…**：底层 bitmap 仍可逐 u 表示；较大 extent 的偏移、长度及设备对齐仍需校验。新增尺寸类别、候选索引、拆分/合并、跨类别借用及策略成本；不能只把 U 改成一个列表。
- **划分独立 arena，各有固定单位**：需要明确 arena 身份、几何与持久格式、容量归属和迁移路径；会有某类别空闲而另一类别不足的失衡问题。现有 category=12 独占/单一 Data 几何契约不能直接视作已支持多个 allocator。
- **任意字节粒度或非共同单位倍数**：当前位图无法精确表示。要重新设计子单位所有权和空闲表示，并处理设备 IO 对齐、缓冲/RMW、校验粒度、共享引用与回收原子性。即使数学上可求 gcd/lcm，也不代表运行成本或兼容性已解决。

U 变小通常增加 bitmap 位数、校验/映射粒度与维护工作；U 变大通常增加小请求内部浪费。内存地址对齐还受 device.memory_alignment 约束，不能仅靠 extent 偏移对齐推断缓冲区可直接 IO。以上是待测取舍，不作为这次布局调研的前置改造。

## 3. 当前贪心为何会错过可行布局

源码入口：[data_allocator.cpp](../../src/storage/disk/data_allocator.cpp) `Impl::Reserve` 312–402。

1. 从低地址到高地址递归扫描。当前 run 达到整个 need 时，清空先前片段，直接使用该 run 的前 need 个单位（353–356）。
2. 遇到不相邻的下一段时，保存上一 run；`save_fragment` 只在已选不足且片段数小于 K 时加入，最多取剩余需求（336–347）。
3. K 个名额已满后，后续较大的、但仍小于整个 need 的 run 不会替换它们。
4. 即使已选片段合计够用，扫描仍会继续寻找单一连续 run，直到找到连续 run、完成扫描或触达搜索预算。
5. 没找到连续 run 时最终再保存末段。若已选仍不足：完整扫描且 seen<need 才报 NoSpace；其余报 ResourceUnavailable（390–395）。这里“错误失败”指相对可行性而言的拒绝，不是现实现误报 NoSpace。

静态反例（各 run 中间至少有一个不可用单位，扫描预算足够）：

| 地址顺序 | 长度（单位） | 当前行为 |
| --- | ---: | --- |
| run A，例如 [0,2) | 2 | 下一段到来时保存，selected=2，占 1 个名额 |
| run B，例如 [3,5) | 2 | 下一段到来时保存，selected=4，占 2 个名额 |
| run C，例如 [6,12) | 6 | 小于 need=8，不能单独触发连续成功；名额已满，末段无法保存 |

设 K=2、need=8，总空闲 10 单位，当前代码最终 ResourceUnavailable；但 A+C（或 B+C）恰好 8 单位、2 段，可行。这里每个范围严格单位对齐；与“非标准字节候选”无关。本轮未运行反例程序，此为代码路径推演。

## 4. 候选应保存什么，选择后如何生效

### 4.1 候选不是容量计数

对一次 Reserve，建议研究的最小候选语义是：

```text
(context/region identity, start_unit, length_units)
+ 如跨锁或跨请求保存，再定义 generation/epoch 或等价校验依据
+ 可选：评分、发现顺序、触及 bitmap-record 数等派生信息
```

`start_unit` 和 `length_units` 是必需信息。只存“长度 6”无法知道是哪 6 个单位、是否重复计数、是否与其他候选重叠，更不能产生正确的持久位图修改。当前源码没有现成的“free-run generation”字段；不能在建议里假装已有。

同一个 maximal free run 若衍生多个候选切片，必须标明共同来源或做重叠检查，组合时不能把同一单位算两次。与其先产生任意小片段，低风险路线可先保留已合并的完整 run，最终按需裁剪。

当前 reservation 已持有 `shared_ptr<AllocationContext>`，提交时核对 context 身份和 Pending phase（185–200、420–428）。在一次锁内扫描、选择、置位的临时候选中，context 身份可由容器所属调用隐含携带，无须为每段强加持久版本。若脱离锁，B snapshot 版本也**不足以**证明候选仍空闲，因为另一个 Reserve 只改 R，不更新 B 版本。

### 4.2 按精确位掩码更新，不按候选计数扣减

选中 `[s,s+l)` 单位后，对应字节范围是 `[s*U,(s+l)*U)`：

- `AllocationContext::EachWord` 92–103 将范围拆成 word index 和精确 mask。
- `Change(Words*,...)` 104–109 执行按位 OR 设置、AND NOT 清除，并更新受影响的层级摘要。
- `Reserve` 398–400 只在整个布局成功后一次性把所有选中范围写入 R，再增加 reservation ticket。
- 后续 `Impl::Change` 440–464 将涉及的 bitmap records 从调用方 base 读出，针对这些 mask 改位，与相关元数据一起提交 B。

例如取 run C 中的 4 单位，只应置对应 4 位，其余 2 位继续空闲。临时候选向量在调用结束后销毁；若未来有跨请求 free-run 索引，则应相应删除/截断/拆分具体区间并维护合并，绝不能仅“池中数量减 1”。

## 5. 锁域、预留、提交与释放的安全边界

| 阶段 | 现实现的保证及必须保留的条件 |
| --- | --- |
| Reserve 扫描→选择→设置 R | `Reserve` 324–401 的 `c.mutex_` 覆盖整个过程。其他 Reserve、lease 析构、C/Q 的最终 RAM 更新不能在中间改变这些位；候选池若留在该锁域无需新增跨锁校验，但会延长临界区。 |
| 取消/IO 生命周期 | `AllocationReservationState::~...` 185–200：最后一个共享持有者退出，Pending 才清 R；`Lease` 212–219 与头文件 48–51 要求持有至真实 IO 完成。不能选择失败就释放仍在写入的空间，也不能把 reservation lease 当已提交对象的读者 pin。 |
| Commit/Release/SetQuarantine | `Impl::Change` 404–478 由 `commit_mutex_` 串行化持久 C/Q 变更；在短暂 bitmap 锁下验证身份与占用，等待 B/IO 时不持 bitmap 锁。其他 Reserve 可并发进行。 |
| 提交中的占用 | Commit 的 R 保持到 Durable 后才清除；Release 的 C 保持到 Durable 后才清除，所以都不会在提交窗口被复用。 |
| 隔离变更 | `ReservationFence` 148–160、`Change` 435–438：提前设置临时 R，防止 Q 的 B 提交窗口被 Reserve 穿透；fence 在最终 bitmap 锁释放后撤销。 |
| B 提交及冲突 | allocator 不刷新传入 base（462–464）。`MetadataEngine::Commit` 1725–1736 由 writer mutex 串行化，检查 base 是否为当前发布版本；旧/外来 base 抛冲突，调用方必须重新验证相关元数据。 |
| 持久失败/结果不明确 | `Change` 465–477：收到非 Durable 结果后关闭 allocator 接纳，reservation 转 Unknown；不能把这类失败当确定回滚并立即复用。B 的 Publish 1490–1493 同样停止接纳。与提交接纳前抛出的 stale-base/预算异常区分。 |
| Release 的上层前提 | [data_allocator.h](../../src/include/storage/disk/data_allocator.h) 74–89：allocator 独占 B category 12；调用方必须先校验/移除持久引用并排除新读者及在途 IO。布局算法不能绕开 F13/F14/GC。 |

这里有两种不同“原子性”：Reserve 的可用性判定和 R 置位是 **RAM 锁下不可分割**；对象映射和持久 C 位是 **B 的同一持久事务**。前者不是磁盘提交，后者也不是一条硬件原子写覆盖正文、所有页和位图。不要混用这两个保证。

## 6. 临时候选池与跨请求索引是不同方案

### 6.1 单次 Reserve 的临时池：优先调研的范围

从本次 `visit/emit` 已经扫描出的 run 中维护有限候选，选完立即设置 R，整个过程仍持 `c.mutex_`。不额外查询 B、不新增独立 WAL，也不跨请求保留“空闲事实”。

可考虑 M 个多样候选（按长度、地址区间、触及 bitmap record 等分组）与独立的最大 K 个已扫描 run。这里 M、评分和组合预算都**尚未定义/接受**；现有 K 只限制返回 extent 数，不自动等于合理候选容量。应先测量，不能把“多样”当可行性证明。

风险是临界区增长、临时候选内存、排序/评分与组合搜索成本。需要保留“先完整形成布局，再置 R”的异常安全顺序，禁止先抢若干范围后搜索失败遗漏回滚。

### 6.2 跨请求缓存/索引：另立维护议题

若想避免每次扫描而长期保留 free runs，需要处理：

- Reserve 设置 R、Pending 最后一个 lease 退出清 R、Release 清 C、Q 置/清及其 fence、Close/Open 和错误停服；Commit 的 R→C 通常不改变 free 集合，但仍需保证维护时序一致。
- 区间截断、拆分、合并、重复候选、不同请求同时命中、allocator 重开后的旧身份、索引内存/重建预算。
- 在统一锁下同步维护，或采用明确的 generation/epoch、精确重验和重试边界；仅缓存 `(start,length)` 后无锁使用不安全。
- 如索引仅是提示，使用前必须在 bitmap 锁内对全范围检查 `Free` 并一次性占用；提示失效只能重选或退回 bitmap，不能覆盖他人预留。重验通过仅证明当时可占，不证明缓存覆盖完整。
- 释放锁进行组合计算时，所选区间可能已被别人改变；需要重新校验、处理饥饿/重试成本，或者先持有 reservation，而后者会改变当前资源占用协议。

因此“增加候选池”首先要写清生命周期；临时向量和长期 free-space 索引不可在设计、正确性与性能结论中混为一谈。

## 7. 两条改进路线的比较

| 议题 | 路线 A：保留连续优先，仅失败时回退 | 路线 B：候选池优化布局目标 |
| --- | --- | --- |
| 行为目标 | 保留原策略已成功时的范围；只有无连续成功且旧片段不足时，尝试本次已扫描最大 K 段。 | 在已看到的候选中比较布局，可能主动改变原来会成功的选择。 |
| 连续分配 | 找到可独立满足 need 的 run 仍按当前方式立即成功。 | 可以仍保留优先级，也可能为了保留大 run 而选多个小 run；须先确认目标。 |
| 核心收益假设 | 减少“前 K 小段占满名额”的拒绝，例如 2/2/6。 | 在成功率、extent 数、后续大请求可用性、局部性和持久元数据成本之间取舍。 |
| 基本结构 | 同一次扫描旁路维护 top-K，不改变现有成功路径的布局；元数据格式不必因此变化。 | 有界多样候选池，必要时加独立 top-K 可行性回退，限制评分/组合工作。 |
| 主要风险 | 即使只在失败时使用，top-K 的维护仍增加扫描 CPU/锁时间；预算截断仍可能失败。 | 启发式淘汰可能丢关键 run；评分会改变空间演化，组合搜索可能昂贵，不能声称全局最优。 |
| 当前状态 | 待研究的较低风险选项，不是已批准补丁。 | 进一步研究，不与修复上述拒绝问题捆绑实施。 |

路线 A 必须先按地址把相邻 free chunks 合成 run，再维护 top-K，避免把跨摘要边界的一条连续 run 当多个独立候选。相同长度的 tie-break（例如较低地址）需确定，以便复现。若输出顺序发生变化，还需确认对象数据按 Extents 顺序划分、只在最后一个 allocation 放不足 U 的 padding 等现有契约。

路线 B 的目标应先冻结。例如：

- extent 数少通常减少 IO 成员和映射条目，但不等于后续碎片最少。
- 优先消耗小 run 可保留大块空间，却可能增加本次 IO 和元数据。
- 地址靠近可改善某些访问局部性，但不能未经测量就推断 SSD 或具体后端更快。
- 触及更少 bitmap records 可降低部分 B 更新成本，但 B 树页变化、checksum/ownership 条目、Journal 编码仍需计入。

纯粹为满足“容量+最多 K 段”的问题，不需要组合搜索；top-K 已有简单判据。只有增加这些布局偏好或额外约束后，才有必要论证更复杂的搜索。

## 8. top-K 可行性保证：成立条件和预算限制

设一次固定可用空间状态中，所有**互不重叠的 maximal free runs** 长度按降序为 `l1 >= l2 >= ... >= lR > 0`，请求 n 个单位，最多 K 个 extent。

在以下条件下：

1. 已完整枚举这一状态下所有可用 run，且跨 word/摘要边界正确合并；
2. 每个 run 可按整数单位取任意不超过其长度的部分，允许仅取前缀；
3. 没有除此之外的分区、颜色、额外起始对齐、最小 extent 长度、不可跨边界等限制；
4. 选择到设置 R 期间空间状态稳定，或在置位前完整重验并处理变化；

则存在不超过 K 段的 n 单位布局，**当且仅当**
`sum(l1 ... l_min(K,R)) >= n`。

理由：任何不超过 K 段的布局贡献不可能超过 K 个最长 run 的总长度；反过来，从这些 run 依次取需要的单位，并裁剪最后一段即可。无需精确子集求和；如果未来要求 run 必须整段使用，该充分性即不再按上述理由成立。

例如 2/2/6 的 top-2 为 6 和 2，合计 8，所以在这些前提下可构造成功布局。若多个候选是同一 run 的重叠切片，它们不能当作不同 run 相加。

**搜索预算改变的是“看到了多少”，不是上述数学结论。**

- 当前 `max_search_nodes_` 在 `visit` 363–365 限制层级节点访问，不保证全域扫描，也不是组合搜索步数预算。
- 对已扫描的互不重叠 run，top-K 总量足够就已有可行证据，可以安全成功；包括扫描截断时已知空闲的 run 前缀，但不得把未知延伸长度计入。
- 已扫描 top-K 不够，而扫描耗尽预算，只能说明“本次证据/预算不够”，不能声称全局无解；后面可能存在一个大 run。
- 完整扫描后 top-K 不够，才可判断在上述纯容量/extent 约束下不可行；若总空闲仍不少于 n，应归 extent 限制类，而非物理 NoSpace。
- 若另设组合搜索预算，评分搜索耗尽可退回已证明可行的布局；不能因为启发式未找到方案就推翻已知可行证据，也不能把资源预算耗尽报告为真实无空间。
- 这个保证只针对当前 Reserve 的空间布局。它不保证后续 IO admission、对象映射条目预算、B 批次/页预算、Journal 容量和 stale-base 检查一定成功。现有 `CheckCommit` 501–510 也只是相关批次预检的一环。

## 9. 成本账本与需要观察的指标

令 V 为实际访问摘要节点数，E 为叶内枚举/摘要发出的 free chunks 数，R 为合并后的 run 数，M 为候选池容量，K 为返回上限，W 为最终范围触及的 bitmap words 数，H 为摘要层数。

| 工作 | 当前/候选成本及边界 |
| --- | --- |
| 发现 free runs | 当前约 O(V+E) 的遍历/位扫描；全空闲摘要可跳过逐位扫描，混合 word 最多有 32 个非空闲间隔分开的 free runs。高度碎片化时仍需读大量 words；不能把 bitmap 搜索称作免费。 |
| 连续合并 | 按地址发出的 chunks 可流式合并，常数状态；需要在 run 完结或扫描截止时正确处理最后一段。 |
| 维护 top-K | 有界最小堆可做到 O(R log K) 时间、O(K) 额外空间（K=1 为常数）；若用线性容器替换最小项则是 O(RK)，须按实际实现评估。 |
| 多样候选池 | 大小 M 的池可有 O(M) 空间；维护复杂度取决于分桶/排序/评分策略，不能默认等同 O(R log M)，也不能默认与 K 共用预算。 |
| 组合/打分 | 枚举至多 K 个候选子集的规模可达 sum(C(M,j), j=1..K)，不是“池有界所以便宜”。需要独立节点/时间/内存上限；动态规划若按 n 单位展开，还会受请求大小影响。 |
| 最终置 R | `EachWord/Change/Update` 92–109：O(W) mask 操作；每 word 的上层重算扫描至多 64 个孩子/层，粗略 O(W·64·H)，可能重复触及同一祖先。本文未提出优化它。 |
| 持久更新 | `Impl::Change` 440–464 按触及的 bitmap record 聚合；`CheckCommit` 501–510 计算实际记录数。extent 数相同也可能触及不同数量的记录，并产生不同映射/校验/B 树页和 Journal 成本。 |
| 并发成本 | 上述扫描、池维护、组合与 R 更新若都在现有锁内，会延长其他 Reserve、lease 归还及提交最终 RAM 更新等待；只看单线程吞吐不够。 |

计划评估的指标（尚无本轮测量值）：

- 在独立可行性 oracle 下的错误拒绝率；分开计数 NoSpace、extent 约束、scan budget、selection budget、reservation Busy。
- Reserve CPU 时间与延迟 p50/p95/p99、bitmap mutex 持有/等待时间、并发吞吐、取消/归还延迟。
- 实际 V/E/R、候选维护次数/替换次数、峰值候选内存、组合展开节点、各级回退次数。
- 每次 extent 数、大小分布、物理跨度、实际 IO 成员数；完整读写路径延迟与吞吐。
- 总 free units、最大 free run、run 数/长度直方图、最大 K 段容量、后续大请求成功率；在同一分配/释放序列下比较空间演化。
- 触及 bitmap-record 数、对象映射/ownership/checksum 条目数、B 批次编码字节、Journal 字节、元数据写回量。
- 有效对象字节与已占分配容量之差，单独统计内部浪费；不要用它代替 free-run 外部碎片指标。
- 固定 U、设备、预算、初始空间、请求序列和随机种子，先比较相同扫描预算，再比较相近 CPU/延迟预算；两种比较回答的问题不同。

## 10. 后续验证场景与独立判据（本轮未运行）

| 场景 | 预期判据 / 风险 |
| --- | --- |
| 2/2/6，need=8，K=2 | 现实现静态预期拒绝；候选方案应能给出精确 8 单位、最多 2 段、均空闲且不重叠。oracle 枚举允许布局，不调用候选策略本身。 |
| 后方单一大 run | 例如 2/2/8，need=8：路线 A 保留连续优先和原成功范围，不能因前方已凑够碎片就改变语义。 |
| 原策略多段已成功 | 路线 A 不改变原 Extents；同长 run 的确定性与地址顺序需单独覆盖。 |
| 跨 64 位 word/摘要层边界 | 相邻 free chunks 必须合并；不能重复计数、切成额外 extent 或漏掉末端不足 64 单位的有效尾部。 |
| 不足 U 的区域尾部、非 U 倍数请求 | 容量=floor(size/U)*U，请求按 ceil 舍入；预算只差一个字节时也不能超配；对象 padding 与逻辑长度分别验证。 |
| 全扫描与 budget 截断 | 关键大 run 在预算之外时允许 ResourceUnavailable；预算内已有可行布局时可成功；完整容量不足才可 NoSpace。 |
| K=1、K 大于 run 数、总量刚好/差一个单位 | 对照独立单位集合和完整 top-K 判据，覆盖裁剪末段及空候选路径。 |
| 小规模穷举空闲布局 | 对固定小 N 枚举 C/R/Q 合成的可用单位集合，用独立枚举至多 K 段的 oracle 验证完整扫描条件下保证；不只镜像实现的贪心逻辑。 |
| 并发 Reserve、取消和 lease | 返回集合互不重叠；主 reservation 放弃后，IO lease 未退出不得复用；失败不得残留部分 R/ticket。 |
| Commit/Release/Q 的 B 提交窗口 | 暂停真实提交时仍排除受保护范围；其他合法范围可申请；覆盖 fence、旧 base 冲突和同一 bitmap record 的并发请求。 |
| B/IO 非 Durable、重开恢复 | 不确定结果后停止接纳；恢复的对象映射/ownership 与 committed 位同进同退；不能靠返回错误推定回滚。 |
| 反复小/大请求与释放 | 同一轨迹比较错误拒绝、临界区时间、run 分布及未来大请求；专门检查“保留大 run”是否增加当前 IO/元数据成本。 |
| 跨请求索引（仅若另行立项） | 失效、分裂/合并、重复候选、ABA/重开、重验冲突和重试上界；旧索引不能覆盖新 reservation。 |
| 多粒度（仅若另行立项） | 几何/格式不匹配拒绝、设备 offset/length 与 memory 对齐、跨类别所有权和恢复；不得默认为这次算法测试的一部分。 |

历史入口：[f12_execution_20260930.md](f12_execution_20260930.md) 31–42 行列出了 F12 六项集成场景，涵盖层级扫描、lease、原子提交、隔离提交窗口和恢复；该文说明测试源码在归档包内。本轮只阅读历史记录，没有解包、重跑或把历史通过结论扩展为新算法验收结果。新方案必须先讨论具体判据和预算，再决定必要实现及验证。

## 11. 未决事项与下一步讨论顺序

1. 用户是否只希望减少已有可行布局的拒绝，还是接受改变成功分配的布局？先分开路线 A 与 B。
2. 是否坚持连续优先、原成功布局和地址顺序？若选择保护大 run，收益目标与权重如何定义？
3. 先做单次 Reserve 临时结构，还是有证据需要跨请求索引？后者应单独证明维护收益超过并发/失效成本。
4. K、M、扫描预算、候选维护预算和组合预算的关系，以及耗尽时返回值/回退语义，均需冻结。
5. top-K 的保证是否只以当前单一 U、任意整数单位前缀、无额外约束为范围？后续新约束必须重新证明，不能继承原结论。
6. 采用哪些可复现请求/释放轨迹，先测错误拒绝率还是端到端吞吐？怎样避免只优化合成小例子？
7. 需要何种独立统计才能分离内部浪费、外部碎片与 B 元数据预算？现有接口是否足够，不能为调研擅自新增生产指标或测试 hook。
8. 实际运行 U 及历史选择理由仍未核实；若讨论改粒度，应另行调查部署配置、数据分布和格式迁移，不猜测动机。

在这些问题明确前，本文件保留为调研备忘，不把建议写成工程完成或性能提升结论。

## 附录 A：Engine A/B 与 MetadataBackend 的核查摘要

**A/B 都复用 BusTub，但不是同一套实例状态，也不能把 A 等同于 ObjectIO。** [README.md](README.md) 328–335 定义 A 为业务 SQL、Catalog、表、索引、事务、可见性及页缓存，B 为 FS 元数据引擎。[bustub_instance.cpp](../../src/common/bustub_instance.cpp) 48–98 展示传统 BusTubInstance 构造中 DiskManager、BufferPoolManager、TransactionManager、Catalog 和 ExecutionEngine 的组合；该构造只作为 A 组件证据，不据此推断当前部署一定走传统磁盘路径。

B 的实际复用与扩展：

- [b_plus_tree.h](../../src/include/storage/index/b_plus_tree.h) 59–98 把 PageAccess 抽象成模板参数，默认仍是 BufferPoolManager；[metadata_engine.cpp](../../src/storage/disk/metadata_engine.cpp) 35–49、303–306 用现有 BPlusTree、GenericKey、RID 和内部/叶页组织，注入专用 MetadataPager。
- 同文件 191–302 的 MetadataPager 使用快照读 guard、私有写副本、页分配/free-list 和 generation；309 行起是 B 的 slotted records/overflow value 存储。B 不靠再建一套完整 SQL/Catalog 来管理键值元数据，也不共享 A 的 BufferPoolManager 实例。
- B 增加 MetadataCache、格式/页身份/generation/LSN/CRC trailer（625–642）、FULL/PATCH 重做及恢复检查（1341–1407）、Journal 持久批次后发布版本（1454–1515）、writer/base 冲突控制（1720–1787）、写回与 checkpoint。正文布局选择可以在 DataAllocator 中研究，但 B 的记录布局和写放大同样有优化空间，并受这些格式/恢复契约约束。

**MetadataBackend 定位 Metadata 区的路径：**

```text
已打开 BootstrapStore 的 layout.regions
  -> BootstrapStore::BindRegions()
  -> RegionManager 的绑定与 RegionKind::Metadata handle
  -> MetadataBackend: page_id * BUSTUB_PAGE_SIZE（区域相对偏移）
  -> RegionManager::Resolve: region.Subrange(offset, size)
  -> IOExecutor: 设备绝对范围的 IO
```

对应源码：[bootstrap_store.cpp](../../src/storage/disk/bootstrap_store.cpp) 575–579；[region_manager.cpp](../../src/storage/disk/region_manager.cpp) 27–61；[metadata_backend.cpp](../../src/storage/disk/metadata_backend.cpp) 17–51。物理地址等价于 Metadata 区起点加 page_id*页大小，但区起点来自 bootstrap 绑定，不是硬编码，也不通过 B 自己的对象映射查询，避免引导循环。

Backend 只做固定整页槽的身份、容量、边界和几何适配；不是 allocator、缓存或事务层。页 0 是普通槽，可寻址容量不代表页已分配/有效；页格式与 WAL/恢复由上层 B 负责，见 [metadata_backend.h](../../src/include/storage/disk/metadata_backend.h) 24–38。

## 附录 B：“相关小状态一起原子提交”的真实路径

以普通 `ObjectIO::Write -> Publish` 为具体例子，而不是抽象地说“提交一些小状态”：

1. [object_io.cpp](../../src/storage/disk/object_io.cpp) 509–545：Reserve 得到确切 Data extents，持 lease，写正文并请求 flush；547–559 的 Publish 检查 IO 成功且 writes_durable，然后调用 `ObjectMappingAccess::ReplaceChecked`。
2. [object_mapping.cpp](../../src/storage/disk/object_mapping.cpp) 617–620 → 285–306：`Impl::Change` 生成对象版本/大小等 descriptor，`ReplaceChanges` 58–105 生成逻辑偏移→Data 地址映射、allocation 身份/容量、OwnedRange、checksum，以及被替换旧内容的 retirement 状态。
3. 同文件 305 行把上述 mutations 与 reservation 交给 `allocator_.Commit`。不是先提交映射、再单独提交空间位图。
4. [data_allocator.cpp](../../src/storage/disk/data_allocator.cpp) 440–464 将这些 mutations 与 category=12 的 committed bitmap records 合成一次 `metadata_.Commit(base, mutations, payloads)`。
5. [metadata_engine.cpp](../../src/storage/disk/metadata_engine.cpp) 1720–1787 在私有 next 版本修改记录/树；1454–1515 写同一 Journal 批次，确认 Durable 后才发布整个新版本。恢复按完整批次重放页变化（1341–1407）。

这些“小状态”是相对于对象正文而言的映射、归属、位图、版本、长度和校验记录，数量仍受预算约束，不意味着它们永远很小。它们必须一起变化：若先公布映射而对应位仍被当作空闲，另一个请求可能覆盖对象；若只提交占用而丢了映射/归属，则可能遗留不可达空间。B 的共同提交使可见和恢复的版本不会合法地只包含一半事实。正文已经持久、但元数据尚未提交时不应变成新可见映射；这仍不等于正文与元数据是一次硬件原子写。

另一个实际例子是回收：[object_reference.cpp](../../src/storage/disk/object_reference.cpp) 436–488 生成 OwnedRange/PendingRange/Allocation/Descriptor/Checksum 的更新，并通过 `allocator_.Release(base, ranges, changes.Take())` 与 C 位清除共同提交。引用和 IO 安全门禁由上层负责，allocator 不会因为逻辑映射消失就自行释放。

Common/Deferred 扩展还可沿 [object_mapping.cpp](../../src/storage/disk/object_mapping.cpp) `ObjectMappingAccess::Prepare/Apply` 464–606 追踪：检查 reservation 的精确 ownership partition，收集控制记录、Deferred 描述与 Journal payload，再一起进入 B。它是额外路径，不应把普通 Write 的“正文先 durable”顺序套到所有 Deferred 情况。

## 交付与验证记录

本轮新增文件仅为 `docs/storage_redesign/data_allocator_greedy_research_20261025.md`。源码与行号已静态核对，文件采用 UTF-8；不修改既有文档，不写入辅助脚本，不修改算法/配置/测试。交付前检查目标文件存在、Markdown 本地链接、版本及 Git 变更范围和空白问题。

未运行任何编译、项目测试、基准测试、故障注入或实机 IO；没有性能测量结果，没有创建提交或推送。文中反例、top-K 条件与成本均为本轮分析，未来方案仍待讨论。
