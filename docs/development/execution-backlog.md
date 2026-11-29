---
title: "Pangrova 执行链路与代码命名实施计划"
description: "Pangrova 查询与写入优化、Java 类型和包更名及单机验收计划"
---

# Pangrova 执行链路与代码命名实施计划

当前待办为 A11–A13 的存储与重放权威，以及 N4 发布集成。
工程实施统一归入 [PR #127](https://github.com/pangrova-io/pangrova/pull/127)。
独立回归、故障注入、性能测量和 Native 构建并行。同一协议、持久化权威或部署包的变更按依赖集成。
每项达到关闭条件后即移出待办，相关提交、命令和结果通过实施记录和 PR 复核。

## 实施记录 {#implementation-evidence}

### 2026-11-28 同机基线

- 取基线 `2225d2d53d8981c69bf1a638f92a8c8ca1db519e`。`git fetch origin main` 确认
  `b63549583914d12bd087b12035181bb99a720b8f` 已是基线祖先。从该提交切出
  `codex/implement-execution-backlog`，初始 worktree 无本地改动。
- 主机为 macOS 13.7.8 arm64，8 个逻辑 CPU，16 GiB 内存。Docker 28.5.1 VM 提供
  8 个 CPU 和约 7.65 GiB 内存。使用 Corretto 17.0.20、Maven 3.9.16、Python 3.12.14 和
  `en_US.UTF-8`。系统 Python 未达到 3.10 时，首次构建在协议代码生成阶段退出。
- 基线 `mvn -B -DskipTests -Pnative-runtime clean install` 成功，153 个 reactor 项目构建完成，
  此命令跳过测试。用 `deploy/docker/stage-role-classpaths.py` 冻结角色运行时和 CLI，
  清单 SHA-256 为 `08613b3eb3fa03484332f69988462285d9239addf114c0e81f4189aaced37bfa`。
  该清单包含此前安装的 Native classifier，不能作为同源验收产物。
- `build-lance-ffi.sh` 完成后，`cmake --preset dev-release -S pangrova-worker-native` 拒绝
  既有 Velox checkout 的注册源 provenance。锁定提交的独立副本已通过仓库补丁
  `apply` 和 `verify`。旧 classifier 的进程探测也在首个 Worker 的函数目录握手处失败，
  Completion/Drain 时延、SQL、I/O 及采样数均未取得。原始日志为本机证据目录中的
  `baseline-install-utf8.log`、`baseline-native.log` 和 `baseline-exploratory-topology.log`。
- 首轮可比负载采用 `sql_process_comparison.py`。该夹具使用一个 Coordinator JVM、两个
  Worker JVM、独立 CLI、PostgreSQL 16、LDAP、Iceberg 本地仓库和 TLS Flight。每轮创建独立表，
  写入三个文件，每文件为 `4, 5, 5`，然后交替运行 `SELECT 21 + 21 AS answer` 与
  `SELECT SUM(id) AS answer FROM <table>`，每种查询 3 次预热、12 次采样，结果均应为
  `42`。此负载与 MinIO、独立 Shuffle、CDC 和更大的容量矩阵分别取证。

### 基线源码复核

逐项扫描声明与包路径。61 个旧类型各有一处声明，22 个旧包合计 162 个带包声明的源码文件
（含子包及测试），11 个保留项含 Java 和 Protobuf 各一处 `ColumnMapping`。
仓内命名迁移按下方映射执行。执行条目的源码和既有回归入口如下，关闭条件仍以同源运行证据为准。

| 范围 | 生产路径与回归入口 |
|---|---|
| A4/B3 | `PersistentTenantOverloadE2ETest` 已有独立双 Coordinator 固定到达率路径，`AsyncSubmitSaturationE2ETest` 覆盖提交压力。需要同机当前版本的数据与阶段归因。 |
| A6 | `WorkerHeartbeatBootstrap` 发布全 Worker 在途总量，`WorkerPlacementWork` 对该总量与本 Coordinator 本地计数取最大值。两者的重叠与外部负荷需要分别核对。参考 `SplitPlacementWeightTest` 和 `WorkerHeartbeatIdentityTest`。 |
| A7/A8 | `NativeS3ReadEvidenceE2ETest` 是对象存储 I/O 与读取身份定向入口。验收聚焦受支持格式、精确对象身份与删除语义。 |
| A9 | `TaskRuntimeFilterWire` 与 `RuntimeFilterRpcIntegrationTest` 覆盖控制面，`IndependentLateRuntimeFilterE2ETest` 覆盖真实晚到过滤。主线已包含 build-key range 不可变快照修复 `b325de4c4`。 |
| A10/B5 | `DurableStageShuffleEvidence` 记录持久交换证据，`RemoteShuffleSqlCoalescingE2ETest` 和 `AdaptiveQueryExecutionE2ETest` 提供真实 SQL 入口。 |
| A11/B7 | `PostgresShuffleWindowPublication` 发布 producer window，`DurableShuffleIntegrationTest` 与 `PhysicalTwoWorkerShuffleE2ETest` 覆盖持久状态和数据面。未出现对象的止写证明仍开放。 |
| A12/B8 | 生产入口 `JournaledCdcRuntime` 由写入 journal 查询 checkpoint，`CdcWriteCommitCoordinator` 处理 fenced 发布。`IndependentCdcProcessesE2ETest` 和 `IndependentRelationalWriteRecoveryE2ETest` 提供重放、接管与回读入口。 |
| A13 | `ObservedWriteStagingRecovery` 和 `JdbcObservedWriteStaging` 驱动观测文件回收。现有回收作用域覆盖已报告的本地 Paimon SDK 文件。 |
| B6 | 以 `NativeCapabilityHandshakeE2ETest` 和物理排空夹具核对同源部署及所有权。 |

### 2026-11-28 分批回归

以下日志位于本次运行的本机证据目录。失败项和当前同源验收缺口仍在 A、B 和 N 表中。

| 批次 | 提交和实际结果 |
|---|---|
| A4/B6 | `471cb357a` 扩展同一条 SQL 夹具的 PostgreSQL 计数、Native 文件读取和 Flight 阶段采样。以冻结基线的 Java 测试类路径执行 `javac --release 17` 通过。运行结果等待同源 Native。 |
| A6 | `8490621ce` 在 Worker 注册表恢复时采纳同 incarnation 的较新负载样本，并保留本地退役状态。定向回归在构造 Worker 的旧 capability fixture 时被 descriptor 校验阻止，见 `a6-registry.log`。多 Coordinator 并发派发以及心跳与本地在途计数的重叠仍待验证。 |
| A1/A11/A12/A13 | `56dc818b2` 对缺少对象回执的 Paimon 暂存保留回收义务。定向 reactor 共 104 项通过，包含 PostgreSQL query journal 48 项、journal SQL 1 项、write journal 2 项、PostgreSQL/MinIO Shuffle 33 项和 Paimon 20 项，零失败、错误或跳过。见 `write-shuffle-journals.log`。Shuffle 在 32 批次共享一个写窗口的场景断言 8 条总 SQL，独立测试断言读窗口续租 2 条、关闭 1 条。完整进程路径的 SQL 和排空仍待测。 |

- `29e3204de` 增加双独立 Coordinator 的认证并发重放。4 次相同幂等键提交必须获得同一回执，
  只占用 1 个槽位，并由实际 owner 完成 Flight 交付和退役。`javac --release 17` 已用 reactor
  测试类路径编译该用例，实际进程运行等待同源 Native。
- `baf18f9d0` 的 `shuffle-window-sql-final.log` 由 JUnit launcher 在真实 PostgreSQL/MinIO
  上运行 `DurableShuffleIntegrationTest`，35 项通过。1 批 1 片、32 批 1 片和 32 批 4 片
  各 8 条窗口总 SQL。已准入的 128 次帧检查、manifest 页读取和 payload 读取合计 0 条。
- JDK 17 执行 `mvn -B -DskipTests -Pstatic-analysis verify` 完成全 reactor 的 Checkstyle 和
  SpotBugs，见 `static-analysis-complete.log`。`prepare-e2e-ai-image.py` 已生产本机测试用
  AI 模型镜像和 digest 回执。Velox 专用目录通过确认 SHA-256 的 simdjson 源归档和已安装的
  Boost 配置启动编译，证据见 `qualified-velox-warm-boost.log`。

- PostgreSQL 上的 generation exchange 43 项、JDBC 时间与事务 4 项和 Paimon 规划预算
  11 项通过，见 `extended-java-postgres.log`。同轮 CDC 在默认 Docker socket 探测报错。
  从当前 Docker context 显式传入 host 后，CDC PostgreSQL/Kafka 两组共 41 项通过，
  Paimon 固定快照与资源生命周期 12 项、持久受理 10 项通过，
  `WriteCommitJournalIdempotencyTest` 的 7 项仍在旧 Native capability fixture 校验处退出。
  见 `extended-java-postgres-docker-context.log`。
- `query-peer-http.log` 的 Coordinator HTTP 定向回归 3 项通过。覆盖同 JVM 内两个真实端口、
  PostgreSQL 下的幂等回执、并发等待、诊断零 journal SELECT、显式回执恢复与取消。
  双独立 JVM 和出错 Worker 的组合仍待同源验证。
- `b59ce4b58` 将已准备但未进入传输的本地预留加入 Worker 心跳负载，已进入的 attempt
  继续用较大值处理重叠，保留精确释放边界。控制模块 reactor 定向编译成功，20 项中
  4 项通过，16 项在旧 Native capability fixture 校验处退出，见 `a6-placement-reactor.log`。
- `50795527e` 将 manifest PUT 的对象元数据绑定到该次写入的 UUID，补偿清理只结清
  对应的对象键和预留。真实 PostgreSQL/MinIO 上 `DurableShuffleIntegrationTest`
  35 项通过，覆盖两次同键 PUT 在分批清扫中分别结清。见
  `shuffle-exact-manifest-reservation.log`。未出现对象的远端止写证明仍开放。
- `7ba8d6949` 将本地 Paimon SDK 已报告文件的 inode 与时间戳纳入回收指纹。
  `PaimonDistributedDeleteCommitTest` 在 macOS JDK 17 Maven reactor 和 Linux arm64
  Temurin 17 容器中各 21 项通过。Linux 实际验证了同长度替换保留、原对象删除与重复清理，
  两端都解码了不带指纹的历史 v2 fragment。见 `paimon-file-identity-macos.log` 和
  `paimon-file-identity-linux-staged.log`。
- `fc361160d` 把 macOS 进程 user/system CPU 合计加入角色采样。Mach 时间单位转换在本机
  对齐进程 CPU 时钟，独立 JDK 17 子进程的探测取得 3 组 CPU、RSS 和 heap 样本。
- Native SDK 使用固定 Velox 提交 `3da0390118fa4b0addbfbdeb03f438ec1b1237a6`，
  通过仓库补丁检查并重建 archive 和 provenance。Release 目标
  `pangrova_native pangrova_function_export` 链接成功，arm64 dylib SHA-256 为
  `15d51352c077e5d3b440a3b772377b86ba9e49a24dadc8365a35b257fb6146b3`。
  基线和候选的 Native 源码及 Protobuf 定义相同。见 `native-release-build.log`。
- 基线 `2225d2d53` 和中间候选 `3eec8e2b9` 以同一 Native 库各完成 153 个 Maven reactor
  构建。角色清单 SHA-256 依次为
  `95094e928f2de8f4d2889a2a5114f728af0225ccd39c8b26cfd195c057ef90eb` 和
  `56f8a88ab3b14c1be7cb5e1f7171c6d2620764e0e9b6f62fbd8e59e700809b5b`。
  `qualified-handshake.log` 的打包 JNI 握手 1 项通过，实际二进制目录已在 `a1720b2a4` 更新。
  `qualified-protocol-owner.log` 的协议测试 611 项、`qualified-coordination-selected.log`
  的真实目录关联测试 27 项通过。注册表恢复定向测试另有 9 项通过。
- 首个同源基线探测启动 Coordinator、Worker 和 CLI，DDL 已返回 NONE，基准误用
  STREAM 断言后停止，0 条计量样本。`ebb434c45` 调整 DDL/DML 注册为命令语义后，
  候选探测取得 2 条正确结果，各有 Native Flight 末批和实际 task drain，租户占用归零。
  两次普通查询各观察到 0 条 journal SELECT、2 条 journal INSERT，分别涵盖新受理与派发。
  Iceberg 扫描读取 1464 字节，3 次数据读取和 6 次元数据读取。这次探测与构建重叠，
  不用于基线性能比较。后续 `b02777e80` 增加读取公开 DRAINED 状态的断言。
- 首轮同源独立进程的本地 SQL 和 Flight 取消各通过 1 项。同轮双 Coordinator 重放返回
  429，晚到过滤缺 Native ACK，远端 Shuffle 的两项无 hint 合并检查通过、两项选择性
  Join 的生产者写流失败。见 `first-process-acceptance.log` 及其各测试日志。
  `0f91bef5b` 修复租户满额时回放已持久化且仍保留的明确幂等键。
  PostgreSQL journal 48 项、内存 journal 10 项、Coordinator 回放 11 项和 HTTP
  指纹 3 项定向通过。候选重新构建后复测进程级用例。
- `IndependentRelationalWriteRecoveryE2ETest` 使用两个独立 Worker、PostgreSQL 和
  Iceberg SDK 回读，通过 6 项。见 `first-process-acceptance.log`。
  `58cde1142` 将远端 Shuffle Service 的 executable 纳入同源 manifest 并以独立进程启动，
  接入同机 PostgreSQL、MinIO 和 TLS。首次独立 Shuffle 复跑定位了写流上限 4 过小；
  `f5038a586` 为这个 SQL 夹具设定 16 条流、48 MiB 聚合入站缓冲与 4 个 I/O 线程。
  此后 `RemoteShuffleSqlCoalescingE2ETest` 4 项通过，日志记录实际 Shuffle、Coordinator、
  两个 Worker 和 CLI 的 PID。见 `signed-and-capacity-process-acceptance.log`。
- Release Native 首轮 CTest 跑了 4391 项，4388 项通过。`de6fcfe79` 修复并发
  generated-value 夹具的临时路径碰撞，`34629a3e0` 补齐历史 Velox checkpoint 的反向
  S3 patch，相关复跑 7 项全过。见 `native-tests-full.log` 和
  `native-tests-qualification-retry.log`。
- 第三项 Native 失败来自本机既有 Arrow dylib 的弱符号合并。仓库的
  `PANGROVA_NATIVE_BUILD_PHASE=arrow-flight` 重新构建并验证了 Darwin 独立包，
  针对新包运行的 `CanonicalFlightPackageTest.py` 五项通过。见
  `qualified-darwin-flight.log` 和 `qualified-darwin-flight-test.log`。
- 以合格的 Arrow/Flight 包重新链接后的 Release Native SHA-256 为
  `8a65aff4fca301cb400ebf146656d77bb4f365dc29cedb8ad7bb4c5b79fc31ff`，其 Mach-O rpath
  指向验证过的私有 Arrow 包。新函数目录与跟踪夹具逐字节一致。带地址和未定义行为
  插桩的 generated-value 独立目标重复 5 轮，每轮 6 项通过，无 sanitizer 诊断。
  见 `native-qualified-pinned-link.log` 和 `generated-value-segment-asan-ubsan.log`。
- `50050a0fc` 下的独立晚到过滤夹具覆盖 40 个文件、10,485,760 行，比较同一份快照。
  两台 Worker 上收到精确 Native 确认，扫描算子输出从 10,485,760 行降到 8,658,946 行，
  实际读取均为 15,951,120 字节，回读结果相同，task 与租户已排空。此负载下过滤减少
  了扫描输出，已发起的 I/O 没有减少。见 `reachable-peer-and-late-read-metrics.log`。
- `cbc17d6c6` 使用合格 Arrow/Flight 重新构建全部 153 个 Maven 模块，并以同一
  runtime manifest 启动独立角色。基线和候选 manifest SHA-256 分别为
  `f312eda89c9f52b8052728e9ce96a8705524a02d9f9245669740c61317484922` 和
  `32010960598caf8488057f877fa5e59f50850b72770d83f0a9dee7de478e9acd`。
  `final-production-smoke.log` 记录打包 Native 握手 1 项、跨独立 Coordinator
  重放 1 项、晚到过滤 1 项、独立 Shuffle 合并 4 项通过。
  四次认证重放返回同一回执，只有一次 journal 受理。经非 owner 入口恢复签名路由后
  客户端完整读到 Flight EOF，精确 Worker 释放凭证齐全，租户槽位归零。
  晚到过滤的物理读字节均为 15,951,120，扫描输出从 10,485,760 行降到 7,462,913 行。
  Native S3 探针首轮失败在函数目录启动，补齐启动后两次成功读取并收到实际 403，
  随后的进程退出在 AWS SDK 清理阶段崩溃。见 `final-s3-probe-direct.log`。
- Coordinator、Shuffle 和上游依赖的 Checkstyle 与 SpotBugs 定向复验通过，
  见 `updated-static-analysis-retry.log`。
- `e6dadeb28` 修复进程退出时 Velox AWS SDK 的清理顺序，保留普通 Native 停机后的重启。
  `e5f441a72` 的同源 153 模块构建及打包握手通过，Native dylib SHA-256 为
  `c862bd242e1b2563b485cef195c25bd27bfc54f690ed783797a87b967255638c`，角色 manifest
  为 `f73e31ae7c0241c9fcab6ff206b5fafcd25e6f5e35179366fe8429453d6ed59f`。
  `run-native-tests.py --build-dir <release> -- -j 2 --output-on-failure` 实跑 4,391 项全过，
  见 `native-acceptance-ctest.log`。MinIO 子进程正常退出，固定对象长度前后 SDK 请求
  分别为 2 次和 1 次，两边响应体与返回值均为 639 字节，各 0 重试。无效凭证对应 1 次
  真实失败尝试。见 `acceptance-local-sql-first.log` 中的 `NativeS3ReadEvidenceE2ETest`。
- 同一角色包的双 Coordinator 租户矩阵 4 项及独立提交饱和回归 2 项通过。固定到达率
  记录 207 条，其中 122 条实际排空、85 条配额拒绝。已排空请求的首行、EOF、排空
  P50/P95 分别为 68.415/98.723、68.557/98.895、85.623/117.729 毫秒。
  与功能回归同机并行，作为容量回归证据。单独的相同性能负载另作对照。
- `ClusteringE2ETest` 3 项、`AdaptiveQueryExecutionE2ETest` 4 项、
  `IndependentClientCancellationE2ETest` 和 `IndependentPublicationDirectoryE2ETest`
  各 1 项通过，见 `acceptance-local-sql-second.log`。PostgreSQL SQL 预算回归修复旧
  catalog 名称和过时的写入计数后 8 项通过。普通写入观察到 2 次独立 fencing 查询、
  1 次原子 anchor 与租户槽位退役、0 次 materialization attempt 查询。四张表的五个
  alias 只查询 1 次 subject 和 1 次 policy。见 `acceptance-local-sql-budget-retry.log`。
- `caae3d8fc` 对单次 S3 PUT 的明确 `NoSuchBucket` 回应结清对应 manifest 预留或
  producer window。真实 MinIO 与 PostgreSQL 回归覆盖 257 个批次触发外置 manifest，
  验证两种失败均保留失败回执、无残余 write intent，健康路径最终发布并完成清理。
  网络超时和未收到回执的远端退出仍保留补偿义务。
- 同版本交付提交集中到 [PR #127](https://github.com/pangrova-io/pangrova/pull/127)。

### 2026-11-28 同机交错对照

候选 `fe98b8565` 再次从同一提交构建并暂存全部角色，manifest SHA-256 为
`8dea97ea5cfdb3547abf57a133366eda1e5a93ace46a3820de309de00f01b315`。固化基线仍是
`2225d2d53`。基线与候选各自使用合格的 Release Native，保留各自的二进制 SHA 和
编译缓存。独立启动两个 Worker、一个 Coordinator 和 CLI，使用真实 PostgreSQL 目录与
LDAP 鉴权、本地 Iceberg 数据和 TLS Flight。两条 SQL 分别为常量 `21 + 21` 和在三次
独立写入的 `(4),(5),(5)` 文件上执行 `SUM(id)`，两条都必须回读 42。

按基线、候选、候选、基线顺序各独立启动，先每条预热 3 次并确认排空，再每条取 12 次。
每个版本共 48 条有效样本。所有样本读到 EOF、完整的精确 task 释放凭据、公开
`DRAINED` 与零租户槽位。每条正常查询观测 0 次 journal SELECT、2 次 INSERT
（受理与派发）、1 次原子 journal 与 execution 退役、0 次额外 catalog 定义 SELECT。
两边 Iceberg 样本各实际读取文件 1,464 字节，含 3 次 payload 读取和 6 次元数据读取。
这组负载使用本地数据文件，MinIO 的实测在独立探针和 Shuffle 回归记录。

| 版本和负载 | CLI 完成 P50/P95（ms） | Native Flight 首批 P50/P95（ms） | Native Flight EOF P50/P95（ms） | CLI 退出后排空观测 P50/P95（ms） |
|---|---:|---:|---:|---:|
| 基线常量 | 1352.276/1508.436 | 0.085/0.133 | 0.133/0.218 | 47.554/57.988 |
| 候选常量 | 1350.067/1429.537 | 0.086/0.110 | 0.140/0.158 | 48.443/58.339 |
| 基线 Iceberg | 1353.158/1407.432 | 0.086/0.191 | 0.137/0.296 | 47.376/56.365 |
| 候选 Iceberg | 1361.472/1452.907 | 0.082/0.160 | 0.132/0.293 | 45.588/56.155 |

CLI 完成包含每次新的客户端 JVM。Flight 首批和 EOF 从绑定 stream 开始测量，
排空列从 CLI 退出后观测，覆盖公开状态和租户槽位的读取。按 CLI 和排空合计时长计算，
串行吞吐两边均为 0.708 条/秒。按同一采样边界汇总，基线 Coordinator 每轮耗 CPU
2.36–2.43 秒，峰值 RSS 428.28–429.72 MiB。候选为 2.68–2.81 秒和
420.98–491.92 MiB。基线单 Worker CPU 0.58–0.67 秒，峰值 RSS 236.67–341.44 MiB，
候选为 0.56–0.86 秒和 286.20–316.02 MiB。常量 CLI 尾延迟下降，Iceberg CLI
尾延迟和 Coordinator CPU 上升。这两条 SQL 的对照用于定位差异，宽结果、并发写、
慢消费者和远端 Shuffle 的性能门槛继续用各自的负载。

`delivery-comparison-latency.log` 指向四份 CSV、进程资源采样和运行日志，
`delivery-comparison-summary.txt` 汇总同一批样本。命令入口为
`pangrova-testing/pangrova-testing-benchmark/scripts/sql_process_comparison.py`，
每轮参数为 `--warmup 3 --iterations 12`。

另以每条 SQL 预热 1 次、计量 3 次运行独立 JFR 对照。两轮各在 Coordinator 和两个
Worker 进程启动 `jcmd <pid> JFR.start settings=profile disk=true dumponexit=true`。
六份 JFR 均已落盘。Coordinator 的 Java 执行采样从 107 到 90，SocketRead 事件两边
均为 44。候选出现 1 次 Java monitor 事件。Native 方法样本主要是网络等待，Java 栈
出现函数目录与 Substrait 编码以及 JNI task 状态读取。录制覆盖启动和短查询，
目前未把热路径 CPU 差异归因到某一编码或锁。见 `delivery-comparison-jfr.log`、
`delivery-jfr-summary.log` 和 JFR 原始文件。

候选长稳以每条预热 3 次后各运行 150 次，角色进程持续约 487 秒采样。300 条结果
全部正确并实际排空，常量每条 1 个释放 task，Iceberg 每条 4 个。每条均有 1 次原子
退役、0 条普通 journal SELECT 和 0 个剩余租户槽位。CLI 完成 P50/P95 分别为
1340.763/1408.284 和 1345.896/1415.802 毫秒，排空观测为 49.529/56.076 和
50.534/57.282 毫秒，串行吞吐 0.713 条/秒。
Coordinator、Worker 1、Worker 2 峰值 RSS 依次为 471.75、314.94、339.33 MiB，
计量区间 CPU 依次为 24.30、7.89、6.88 秒。首尾可见的打开描述符计数分别为
494/494、404/405 和 402/360。见 `delivery-comparison-soak.log` 和
`delivery-soak-summary.txt`。

本机 `dev-asan` 配置停在 Velox 与 Abseil 包身份校验。现存的 Velox Release archive
选用普通 Abseil，ASan 前缀用于另一批依赖。见 `native-asan-qualification.log`。
原生完整 ASan/LSan 验收继续依赖同源且同样插桩的 Velox 包；此前定向生成值
sanitizer 结果仍只覆盖该目标。

当前可见的 Pangrova GitHub 组织仓库只包含本项目。仓内插件随 reactor 构建，
同版本部署时需要用各外部插件的源码重新构建。

### PostgreSQL 路径预算

| 路径 | 已验收的语句增量 |
|---|---|
| 普通查询完成 | 当前所有者 fencing SELECT 1 次，写入 journal SELECT 0 次，单独退役状态读取 0 次。独立进程上另验证 query journal 和 execution 原子退役 1 次。 |
| 认证查询状态、重连与诊断 | 正常活跃 owner 路径 query journal SELECT 0 次。显式持久回执恢复读取 1 次。不同 principal 的活跃查询状态、取消和 profile 保持 404，随后 journal 或 audit 读取 0 次。 |
| 普通 INSERT 及提交后物理退出 | 独立 fencing SELECT 2 次，原子 anchor 和租户槽位退役 1 次，materialization attempt 读取 0 次。 |
| 受管读取准入和策略 | 单表合并登记与目录读取 1 次，独立登记、目录、角色、授权、行策略及 mask SELECT 均为 0。四个不同表经五个 alias 共用 1 次 subject、1 次 policy 读取，初始表准入 4 次。 |
| Iceberg 具名快照与已发布普通表 | 具名快照正常读取目录指针 2 次，命名空间和表枚举 0 次。热普通查询的精确发布目录、租户目录快照及独立 revision 读取均为 0。 |
| 版本化统计 | 多表 Join 在有持久统计时合并统计读取 1 次，无持久统计时为 0；独立统计与 catalog 读取均为 0。 |
| Shuffle 写和读 | 每个已验证写窗口在 1 批、32 批及 128 片时均为 8 条总 SQL。已准入的帧检查、manifest 页和 payload 读取合计 0 条。读窗口续租 2 条，精确读窗口关闭 1 条。 |

复验入口为 `ReadCompletionDatabaseBudgetE2ETest`、`PersistentTenantOverloadE2ETest`、
`query-peer-http.log`、`shuffle-rejection-verified.log` 和同机对照 CSV。
模块清单、328 个公共 SPI 类型与 365 个文档类引用、Protobuf golden 和 244 个
仓库工具用例已复验。Worker、Worker Server 和 Standalone 的静态检查通过。
Paimon 最新定向 32 项通过，其中枚举预算 11 项，分布式删除与 staged identity 21 项。
见 `delivery-repository-gates.log`、`delivery-worker-static.log` 和
`delivery-paimon-scan-and-write.log`。

### 2026-11-29 CDC 与写入接管

- 用 `fe98b8565` 的角色包跑 `IndependentCdcProcessesE2ETest`，7 项中 6 项通过，
  包括两个连接器的 Worker 丢失与重新派发、Iceberg 已发布快照、maintenance 接管和
  offset 恢复。Paimon 原夹具在已提交发布声明后使 SDK 无法创建 snapshot 临时文件，
  随后进程退出。恢复隔离了无法确认结果的 fingerprint 并保留原 offset。
  见 `delivery-process-matrix.log` 中的 CDC 测试日志。
- `e72ef2d0f` 将可自动恢复的故障注入到真实 PostgreSQL 发布声明提交之前。测试锁住
  该事务，检查原 fingerprint 与未提交的发布声明，终止 Coordinator，再确保旧事务回滚。
  重启复用 fingerprint，发布一个快照后才推进 offset，随后验证暂停/恢复和空闲计数。
  以相同角色包用 JUnit launcher 各复跑该 Paimon 用例与共用屏障检查的 Iceberg 用例，
  各通过 1 项。见 `cdc-paimon-before-publication-direct.log` 和
  `cdc-iceberg-publication-barrier-direct.log`。Paimon 的未知发布隔离仍有连接器专测。
- 同一角色包的独立关系写入恢复 6 项、双 Worker SQL 与优雅重启 1 项通过。
  Coordinator orphan 接管在 PostgreSQL 定向夹具通过 3 项。见
  `delivery-process-matrix.log`。基线与候选角色各 1,180 个 manifest 路径均通过 SHA 校验。
- 同一角色包独立 Clustering 2 项、远端 Shuffle 4 项、COPY 5 项、Paimon DELETE
  16 项、Iceberg V3 deletion vector 12 项通过。远端合并含分组、保留 NULL 与重复的
  双输入 Join 和选择性交换，实际 Shuffle Service、Coordinator、Worker 与客户端分进程。
- 双 Worker 夹具首次 19 项通过，1 项 SQL 预算断言要求 5 次。冻结基线和候选
  都观测到 4 次。定向 Java 调用栈验证快照绑定两次校验、split 枚举前和枚举后各一次。
  `6bb46994e` 更新对应断言，完整双 Worker 复跑 20 项通过。DECIMAL 扫描 800 行，
  输出 16 行局部聚合状态，Shuffle payload 9,816 字节。见
  `baseline-two-worker-decimal-sql-retry.log`、`candidate-decimal-fence-trace-retry.log`
  和 `delivery-two-worker-fences-rechecked.log`。
- 按构建规则分别启动 8 个 Native runtime owner JVM。WorkerBootstrap 5 项、
  NativeExchangeTransportExternal 6 项、WorkerShuffleChannelAdmission 1 项、
  NativeShuffleEgressContract 1 项、NativeAiFailureProjectionRegistration 1 项、
  WorkerMembershipAdmission 1 项、COPY 指定版本重启 1 项、本地 governed FILE SQL
  4 项全部通过。见 `delivery-isolated-native-owners.log`。

### 2026-11-29 发布候选同源复跑

`abfff3259` 用隔离的 Maven 缓存重做 `mvn -B -DskipTests -Pnative-runtime clean install`，
153 个 reactor 项目成功。Coordinator、Worker、Native、Shuffle Service 和 CLI 的 1,180 个产物
文件通过独立 SHA-256 清单校验。清单 SHA-256 为
`d263b90e6eca175a214a9925979e85204f93fc58da6422b2f4f388c2ff83a491`。
同源 Activation Smoke 3 项通过。见 `final-delivery-stage.log`、`final-delivery-smoke.log`。

同一版本的 Native JNI 独立进程与真实 MinIO 复跑对象长度和缓存。固定长度由 2 次请求减为 1 次，
两种读取都返回 639 字节。启用缓存后，首次读取 2 次，热读 0 次。切换租户或目录 revision 各需
2 次实际请求，错误凭证发送 2 次请求后失败。成功读取均回报 128 行，并释放各自的 Native owner。
见 `final-delivery-native-s3.log`、`final-delivery-native-cache-probe-r3.log`。

用只转发并记录字段的 loopback HTTP relay 重跑 Native/MinIO 测试，1 项通过。无长度提示为
一次 HEAD 200 和一次 GET 206，已知长度只发同一 GET，范围为 `bytes=0-638`。缓存冷读
另发 `bytes=4-252`，两次共 888 字节，其中 249 字节与整文件预读重叠。热读无请求，
切换租户或目录版本重新走两个范围。错误凭证得到实际 403。所记录的正常 HEAD/GET 请求
header 序列化长度为 738/763 字节，TCP/TLS 和 Arrow 帧分别留给传输测量。
见 `final-delivery-native-s3-wire.log` 和探针目录的 `http.ndjson`。

### 2026-11-29 生产 Linux 镜像进程恢复

用 JUnit launcher 执行 `CoordinatorRestartChaosTest`，Docker 运行 CI 生成的 Linux amd64 镜像，
image ID 为 `sha256:627500f80d3e3cf81f84de46e78cba089299d6ee7881ee7a03197ba0581e989e`。
镜像标注 `1e010b9ee8ba79d14fea81247a55d1ff1e726609`，其 Git 树与 `fe98b8565` 一致。
该用例使用真实 PostgreSQL、LDAP、Toxiproxy、独立 Coordinator、Worker 和客户端 TLS Flight。

- 断开 Worker 控制网络、重新注册、杀死 Worker，再启动同名实例。旧查询先返回 `FAILED`，
  仍占一个租户槽位。替代进程证明旧 attempt 退出后才返回 `DRAINED`，槽位为 0。
- 在持久事件为 `QUEUED`、活跃投影为 `RUNNING` 时，核对真实 Native 回报标识、派发记录、
  owner incarnation、fencing token 和 admission seal。暂停真实 Worker 并杀死 Coordinator。
  新进程对原签名回执返回 `QUERY_RECOVERY_PENDING`，保留槽位。
- 恢复 Worker 后，客户端以原回执取回已完成查询的 `FINISHED` 和 `UNAVAILABLE`，
  以及中断查询已物理退役的 `FAILED` 和 `NONE`。之后生产 Flight 继续返回 42，槽位归零。
- 用例 1 项通过，零失败或跳过，包含 amd64 emulation 启动及故障注入共 428.155 秒。
  前几轮定位了旧状态断言、签名配置、HTTP 转发与夹具在重启期间持有的数据库锁。
  见 `delivery-production-image-chaos-r6.log`。
- 用同一生产镜像加测受理响应在客户端被丢弃。真实服务已返回 HTTP 200；恢复同一幂等键后，
  PostgreSQL 中该 principal 与键只有一个受理记录。不同 SQL 返回 409；Worker 死亡并被同名实例
  替换后重放仍得到原回执，保持 0 槽位。完整故障用例再通过 1 项，见
  `delivery-production-image-chaos-r7.log`。

### 2026-11-29 HTTP 受理与签名回执

`QuerySubmissionIdempotencyE2ETest` 在同源候选角色上复跑 3 项通过。覆盖认证请求、不同
principal 使用同一键、SQL 或会话属性冲突的 409、未认证的 401，以及无键提交和失败状态。
真实双 Coordinator 的四路并发重放只受理一次，生产镜像丢失 HTTP 响应后能跨 Worker 替换
取回同一回执。独立 PostgreSQL 测试查验 COMMIT 确认丢失后的原子恢复，正常受理为单条
INSERT。见 `final-delivery-auth-replay.log`、`delivery-production-image-chaos-r7.log` 和
`delivery-full-gate-recovery-r4.log`。

`7f04613a0` 用 `PersistentTenantOverloadE2ETest#reconcilesTheSameDurableAcceptanceAcrossCoordinatorsAfterLosingTheCommitResponse`
验证两个独立 Coordinator/Worker 的联合故障路径。局部 PostgreSQL wire relay 只截断目标
受理事务的真实 COMMIT 确认，另一 Coordinator 用同一键重放。从独立数据库连接核对受理
行号、event ID 与 query ID 前后一致；两个 HTTP 入口返回同一签名回执。经另一 Coordinator
消费 TLS Flight 的 4242 和 EOF，原 Worker 报告实际释放，租户槽位从 1 变为 0。候选
`abfff3259` 角色包、JDK 17 和容器 PostgreSQL/LDAP 上 1 项通过，耗时 92.634 秒。
见 `final-delivery-tenant-commit-response.log`。

### 2026-11-29 独立 Flight 结果状态

`0ac6f74ad` 的 `IndependentLocalProcessesE2ETest` 通过独立 JUnit launcher 运行，实际加载
`2d0521a79` 的角色包。3 项通过，零失败或跳过。空结果保留 Flight schema 和 `STREAM`，
写入成功返回 `NONE` 并退还槽位。另一次查询在客户端读到值 42 和 EOF 时仍为
`RUNNING`，保留一个槽位。客户端取消并放行迟到的 Worker 完成回报后，查询以
`CANCELLED` 达到物理排空，槽位降到 0。见 `delivery-independent-result-dispositions-r2.log`。
同源独立进程另通过延迟 Ready 1 项。夹具扣住真实 Worker 任务提交，期间客户端显示
`PENDING`、无端点且尚未排空。转发原始提交后，独立 CLI 读到 42，查询成功并退还槽位。
见 `delivery-independent-delayed-ready.log`。
写入确认失败 3 项在同一组角色上通过，覆盖 Iceberg、Paimon 和 Lance。实际 Native 完成报告
已带提交分片。拒绝 PostgreSQL 提交确认时，客户端看到 `FAILED`、`NONE` 和空端点，
写入保留原 fingerprint 和 `PENDING`。Coordinator 重启后确认原写入并读回精确行。
见 `delivery-independent-failed-write-disposition.log`。

### 2026-11-29 固定到达率故障与 Flight 背压

`f00256a11` 用 `PersistentTenantOverloadE2ETest#fixedArrivalsContinueAcrossCancellationAndLossOfAResultWorker`
在两个 Coordinator 和两个独立 Worker 上运行，使用同一个 PostgreSQL 租户、Iceberg 数据和
TLS Flight。两段各发出 40 次请求，间隔 125 毫秒，并发上限 4，依次重复常量、点查、扫描、
计数和分组。对照 40 次全部正常排空，故障段 38 次排空、2 次明确配额拒绝。故障段杀死一个
持结果的 Worker，同时取消另一 Coordinator 的活跃查询。旧 Flight 返回连接错误，Worker
失联后查询为 FAILED 并保留一个槽位。同域替代 Worker 报告精确退役后，失败和取消的查询均
已物理排空，租户槽位归零。新 SQL 正常完成。

| 窗口 | 首行 P50/P95（ms） | EOF P50/P95（ms） | 排空 P50/P95（ms） |
|---|---:|---:|---:|
| 对照 | 90.559/130.584 | 90.907/130.931 | 118.263/161.939 |
| 故障 | 72.543/112.589 | 73.127/113.559 | 92.708/139.703 |

百分位采用 nearest rank，统计各窗口正常排空的请求。这是同一次故障验收的样本；
主机同时运行全量 reactor 和插桩构建。用例 1 项通过，耗时 183.249 秒。第一轮在
失联判定前启动替代 Worker，旧结果查询等待超时。第二轮发现
单次长轮询允许返回 RUNNING，第三轮遍历到真实终态。见 `final-delivery-tenant-mixed-fault-r3.log`。

`BackpressureE2ETest` 在同源 JNI 上通过 3 项，宽结果准确读回 8,192 行和
75,497,472 字节字段值。首行、EOF、物理排空分别为 130、408、411 毫秒。
独立 Flight 客户端进程收到首批后被杀死，服务报告 FAILED 并于 35 毫秒排空。
独立 JDBC 取消和 CLI 超时也通过。见 `final-delivery-backpressure.log`、
`final-delivery-cancel.log`。

`1a14f218f` 和 `05bdf2753` 通过独立 JUnit launcher 在 `fdf533c39` 角色包上执行
`PersistentTenantOverloadE2ETest#fixedArrivalsAndCancellationProceedWhileIcebergCatalogSqlIsBlocked`。
两套 Coordinator/Worker 共用真实 PostgreSQL。持有 `iceberg_tables` 的关系锁期间，
另一套接收 24 次请求，间隔 125 毫秒、并发上限 4。17 次排空，7 次配额拒绝各执行一次
精确幂等键查询，其他正常 journal SELECT 为 0。并发超过 1 MiB 的请求返回 413
`PAYLOAD_TOO_LARGE`。取消阻塞的查询并释放锁后槽位归零，点查正常返回并排空。
1 项通过，146.583 秒。见 `final-delivery-blocked-catalog-large-load.log`。

独立 `NativeS3ReadEvidenceE2ETest` 实际把 MinIO 206 响应的首字节交给 Native 后暂停
剩余 638 字节。另一个 Native 任务可完成。取消未提前释放在途所有权，放行后才返回
`TASK_STATE_CANCELLED` 和 `NATIVE_OWNER_RELEASED`。1 项通过，15.119 秒。见
`final-delivery-native-s3-slow.log` 和原始 HTTP 记录 `native-s3-slow-root.txt`。

同一个部署窗口复核目录锁、慢对象输入和大请求。两个独立 Coordinator、两个 Worker
及 Shuffle Service 使用 `fdf533c39` 同源角色，PostgreSQL 和 MinIO 使用独立测试数据。
HTTP relay 实际暂停 448 字节 Shuffle 批次 GET 的剩余 447 字节，PostgreSQL 有该查询的
精确读 pin。目录锁和真实 Shuffle GET 同时在途时，24 次固定到达的独立查询全部完成，
普通 journal SELECT 为 0，超大请求仍为 413。目录查询取消、释放锁后，慢读查询继续
占用唯一剩余槽位。取消后槽位保持，放行真实响应才取得物理排空，MinIO 对象清空。
1 项通过，111.693 秒。结合前述配额拒绝、JNI 对象慢读和取消回归，B3 已关闭。
见 `final-delivery-mixed-s3-catalog-r2.log`、`mixed-s3-catalog-root.txt` 和
`observe-shuffle-store.py`。

### 2026-11-29 角色包阶段采样

在冻结基线 `2225d2d53` 和候选角色包 `fdf533c39` 各启动一个 Coordinator、两个 Worker
和独立 CLI。按相同次序各运行 7 轮常量、三文件求和、排序取前二。42 次实际结果与
预期 42、42、[5, 5] 一致，普通查询状态及授权 Profile 访问的 journal SELECT 总计 0。
常量的阶段数为 1，求和及排序为 2；三个固定文件每次实际 Native 读量为 1,464 字节。
采样包含每个阶段的序列化、分片枚举、校验绑定、派发、完整 Worker ACK 以及 Native
Flight 首批与传输完成。

| SQL | 基线 ACK P50/P95（ms） | 候选 ACK P50/P95（ms） | 基线 Native 首批 P50/P95（ms） | 候选 Native 首批 P50/P95（ms） |
|---|---:|---:|---:|---:|
| 常量 | 34.811/73.463 | 41.229/75.933 | 0.318/0.608 | 0.462/3.112 |
| 三文件求和 | 93.903/184.503 | 96.701/500.727 | 0.262/0.848 | 0.192/2.094 |
| 排序前二 | 67.350/101.985 | 57.409/143.747 | 0.239/2.207 | 0.205/3.155 |

ACK 为同一查询各阶段区间的合计，首批从 Native reader 打开计时。CLI EOF 和排空
包含进程启动与状态轮询。候选窗口与更多构建、回归进程重叠，求和的分片枚举 P95
从 73.897 到 573.084 毫秒。本批用于核对阶段和结果，保留交错对照作为时延基准。
见 `ExecutionPhaseProbe.java.in`、`phase-comparison-root.txt` 和
`final-delivery-phase-summary.txt`。

### 2026-11-29 快速 Worker 替换与查询资源退役

`fdf533c39` 在现有任务存活检查中识别已经进入派发、尚无排空回执的 OUTPUT。
同名且同一 admission domain 的唯一新 incarnation 可以使原 Flight 路由失败。
检查使用本地注册表和精确请求，退出及槽位交还继续等待 canonical drain receipt。

从 `fdf533c39` 重新构建 153 个项目，校验同源 Coordinator、Worker、Native、Shuffle
Service 和客户端的全部 1,180 个文件。SHA-256 清单为
`c7a16b350ff344a2d26fd0d092e594f40682e8b074e0bc2157fb3dbd4dd5715d`。
`mvn -B -Pnative-runtime,static-analysis` 的定向 31 项通过，包括 Calcite 查询绑定、
Worker 注册隔离、旧 Worker 任务重试和精确排空。见 `final-delivery-stage-r2.log` 与
`final-delivery-worker-replacement-gates.log`。

- `PersistentTenantOverloadE2ETest#immediateWorkerReplacementFailsAndDrainsTheAlreadyPublishedFlightRoute`
  1 项通过，66.707 秒。真实 Worker 被杀死后旧 TLS Flight 无法读取，公开状态仍为 RUNNING，
  槽位为 1。替换后明确报告旧 Flight 路由丢失，随后 FAILED、物理排空、槽位归零。
  见 `final-delivery-fast-worker-replacement.log`。
- `8aa941ee3` 以 `IndependentPublicationDirectoryE2ETest#replacingTheResultWorkerReleasesTheGenerationPinAndRemoteShuffleTogether`
  在同源且独立的 Coordinator、双 Worker、Shuffle Service 上通过 1 项。查询持有已发布
  generation pin、PostgreSQL Shuffle allocation、实际 MinIO 对象和租户槽位。旧 Flight 因
  Worker 退出而报错时仍保留 pin 和槽位。同域 Worker 替换并实际排空后，pin、allocation、
  对象和槽位同时清退，generation 保持发布，重跑读完 1 至 4。见
  `final-delivery-replace-output-shuffle-pin.log`。

### 2026-11-29 双 Worker 物理计划对照

`189ca3eb5` 用同源 JNI 和不同 Worker 进程复跑 `PhysicalTwoWorkerShuffleE2ETest`，
21 项全部通过。固定 800 行的排序查询在直读列与仅改列名时回读完全一致；
两边均有两个 Worker 扫描且 Native Project 数量和 CPU 为 0。Native 算子 CPU 合计为
2.571 与 2.927 毫秒，Flight 首批为 0.160 与 4.437 毫秒，客户端全消费为
75.432 与 135.779 毫秒。

同一 192 行快照的分组 SQL 独立取得 NDV 后，局部聚合使 Shuffle 从 192 行、6,816 字节
缩至 16 行、3,744 字节，四组结果完全一致。Native 算子 CPU 合计从 3.400 到 5.730
毫秒，Flight 首批从 0.183 到 0.137 毫秒，客户端全消费从 145.790 到 147.982
毫秒。首批从 Native reader 打开计算，两条对照为实际单次采样。

Iceberg 动态过滤在控制查询先行时曾把两份选中文件读入缓存，过滤查询实际读取 0 字节，
触发冷读断言。调换顺序后仍保留正读量断言，首次过滤实际读取 1,398 字节和 2 个 split，
控制查询为 29,913 字节和 40 个 split，结果逐行一致。见
`final-delivery-physical-two-worker-r2.log`、`final-delivery-physical-two-worker-r3.log`。

`d538a6a64` 在同源角色运行位置删除测量，2 项通过，40.317 秒。小文件有 4,096 行，
删除文件为 1,779 字节。单分片与 10 个范围逐行一致，Native 记录的读取量为
99,588 和 414,639 字节。大文件有 32,768 行、402 个 row group 和 16,384 个删除
位置，未压缩删除文件为 133,199 字节。单分片与 101 个范围同样逐行一致，记录的读取
量分别为 507,881 和 11,997,921 字节。当前本地删除文件走独立读取入口，以上 Native
计数不能归因到删除文件本身。见 `final-delivery-physical-delete-cost-r2.log`。

`952c6527a` 将本地删除文件纳入实际任务读预算，并在同一 driver 的相邻范围之间，
按精确快照、data object、序列、存储绑定及删除文件描述复用位置删除。Release Native
的写入、位置删除和删除向量共 80 项通过。同源双 Worker 大小两组再通过 2 项，
58.502 秒，所有幸存行一致。小文件的单分片与 10 个范围分别计量 101,365 和
428,855 字节。大文件分别为 641,075 和 14,129,025 字节。对照未计量删除文件的
读量，大文件新增 133,194 和 2,131,104 字节，分别等于 1 和 16 次该删除文件长度；
大文件仍由 101 个数据范围处理。结合已验证的精确版本、投影、压缩和 V3 删除，
A7 已关闭。见 `delivery-native-release-r4-targeted.log`、
`final-delivery-physical-delete-cost-r4.log`。

`8705d3835` 的 `RemoteShuffleSqlCoalescingE2ETest#threeInputJoinRetainsOuterRowsAndDuplicatesAcrossRemoteStages`
使用同源独立 Coordinator、双 Worker、Shuffle Service、PostgreSQL、MinIO 和 Flight。
FULL JOIN 后接 LEFT JOIN，逐行验证 NULL、未匹配和重复项共 12 行，检查三个精确数据
快照的完整覆盖和多个阶段的实际 Shuffle payload，以及两个 Worker 的 Native 退出、
对象清空和槽位归零。1 项通过，见 `final-delivery-remote-three-input-r2.log`。

### 2026-11-29 并发写入和 Shuffle 窗口

- `01ce7c96c` 的 `IndependentRelationalWriteRecoveryE2ETest` 并发写入矩阵在同源两
  Worker 上通过 3 项。Iceberg 和 Paimon 同表快照读回 [11, 12]，Lance 读回正式
  发布的单个并发胜者 [12]，三种连接器各自的异表写入都读回 [21, 22]。读回匹配
  fenced committed receipt 的 fingerprint，结果 EOF 后等待实际归还再发下一批。
  另有同源的写入崩溃、接管及确认 6 项通过。见 `final-delivery-concurrent-writes-r2.log`、
  `final-delivery-r2-write.log`。
- `IndependentCdcProcessesE2ETest` 在 `fdf533c39` 同源角色、独立 Kafka 和 PostgreSQL
  上通过 7 项，耗时 1,609.221 秒。覆盖 Kafka 到 Paimon、Iceberg UPDATE、未送达和未确认
  批次重派、快照已发布时接管、维护进程以及实际 offset 确认。`CopySourceReadHttpE2ETest#privateTicketStagesExactVersionAndRestartsFromManagedBytes`
  在同源 JNI、真实版本化 MinIO 与互认 TLS 上通过 1 项，耗时 39.301 秒。Native 拒绝长度
  或版本失配，Worker 重启恢复精确暂存数据，撤权时保护已提交身份。结合并发、未知提交、
  发布快照回读和物理归还的结果，B8 已关闭。见 `final-delivery-r2-cdc.log`、
  `final-delivery-r2-copy.log`、`final-delivery-r2-writes.status`。
- `DurableShuffleIntegrationTest` 及读取泵定向运行 38 项通过。真实 PostgreSQL/MinIO
  上的 1 与 128 chunk 场景均使用 8 条窗口 SQL，读窗口续租 2 条、关闭 1 条，批次
  和块均无同步授权 SQL。两个服务引擎共享权威库，测试覆盖持锁续租、阻塞对象列表时
  其他读/RPC、晚到对象回收和相邻前缀隔离。见 `final-delivery-r2-shuffle-windows.log`。
- `afb8538d9` 的 `IndependentShuffleServicePressureE2ETest` 在两个独立 Shuffle Service
  JVM、共用 PostgreSQL/MinIO、独立 Coordinator 和两个 Worker 上通过 1 项，耗时
  112.858 秒。客户端暂停宽结果消费，转发夹具暂扣该结果原始 Native 退出回执。期间
  两个 Shuffle 路由共 20 次实际 SQL 完成并排空，宽结果保留槽位和对象。恢复消费后
  精确读回 8,192 行和 75,497,472 字节字段值，转发退出回执后 21 次查询均排空，
  租户槽位归零且 MinIO 没有遗留对象。结合窗口 SQL、慢读和租约回归，B7 已关闭。
  见 `final-delivery-shuffle-service-pressure-r4.log`。
- 较宽 `INSERT SELECT` 首轮实际生成 18,899,376 字节 Arrow IPC，超过 JVM child
  allocator。按 16 MiB 切分的第一次修订仍遇到 Arrow Java 把约 9 MiB body 向上取整为
  16 MiB，与现有 4 字节 framing 分配冲突。`51d659713` 将 Native 单流上限设为 8 MiB，
  保留 16 MiB JVM 解码预算。`0134a7b68` 经同源角色验证实际写入 2,048 行、精确内容
  回读、fenced committed receipt 和槽位归零。1 项通过，82.739 秒。见
  `final-delivery-wide-write.log`、`final-delivery-wide-write-r2.log`。

新的角色包由 `952c6527a` 同源构建，1,180 项清单校验通过，清单 SHA-256 为
`e8fd437458454d4f9d4d42bbbb23336a6418977f6c1c6f6dea825fec824750f5`。
见 `final-delivery-stage-r3.log`。

### 2026-11-29 Paimon 枚举验收

`2d0521a79` 的同源角色包通过 1,180 个文件的 SHA-256 校验，清单 SHA-256 为
`e8a72241b64f1ca325920b4436945e258f7c33c94af674210f7c33f7b7403816`。
定向 Maven 通过 11 个本地 SDK 枚举用例。未带文件系统插件的角色包在 MinIO 健康检查通过后仍无法打开
`s3://`；附加同版本 Apache Paimon `paimon-s3:1.4.1` 到独立探测进程的 classpath 后通过。
插件从 Maven Central 获取，SHA-256 为 `ed85d571ef375e79618eebf99e093f45b7b89b90e85264981a5b5b85500ce188`。
[Apache Paimon 文件系统插件](https://paimon.apache.org/docs/1.4/maintenance/filesystems/)

用 `javac --release 17` 编译 `PaimonRemoteManifestProbe.java`，使用 `java -cp` 启动，
加载同源 Coordinator 的生产 `PaimonScanBudget`、SDK 插件和独立 Testcontainers MinIO。
`paimon_manifest_proxy.py` 转发实际已签名的 Range GET，并在返回第一个字节后控制响应。

- 在写入快照 7 后读取已固定的快照 6，六个文件回读为 `[0, 1, 2, 3, 4, 5]`。
  阶段编码预算扣除 29,650 字节。超出 manifest 元素上限时拒绝整个计划。
- 取消与期限用例各观测到两个实际并发 manifest GET。两种情况下均保留正在读的物理资源，
  释放实际响应后各归还一次 permit，并分别返回取消与超时错误。
- 截断用例观测到两个对象共 38 次真实 HTTP 206 尝试，到阶段期限后失败，无部分计划，permit
  归还一次。见 `delivery-paimon-remote-manifests-r3.log` 和 `http.ndjson`。

### 2026-11-29 仓库发布门禁

- Java 命名迁移已关闭。Common、JDBC、策略、解析、计划、协议、连接器和运行角色的分批验收及完整
  对照表随 `62eb27a06` 保留。原清单中 61 个目标声明各唯一、22 个旧包无源码声明，11 处保留
  声明仍在。JDBC Maven 模块名继续为 `org.pangrova.persistence.jdbc.support`。
  [迁移清单和分批结果](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#java-naming)
- 全量 reactor 首轮触发了包所有权、空目录、版本清单和两处旧合同断言。修订见
  `62eb27a06`、`1fb5097da` 和 `f722669da`。迁移清单加入 V144–V155 的实际资源与 SHA-256，
  146 个 SQL 资源全部有对应条目，并保留原有迁移字节。
- 修订后用 `mvn -B -Pnative-runtime,full-regression --fail-at-end -pl … -am -Dtest=… test`
  定向重跑。20 个套件共 207 项通过，零失败、错误或跳过。包括 41 项架构、迁移和镜像契约门禁、
  48 项 PostgreSQL 查询 journal、23 项写入 journal、36 项 PostgreSQL/MinIO Shuffle、
  11 项 Paimon 枚举以及查询指标、HTTP 转发和等待。见 `delivery-full-gate-recovery-r4.log`。
- 全量续跑发现终态测试需要实际 execution anchor、旧 purge 文本匹配需要观察当前组合 SQL，
  以及回放测试应同时核对持久原始 protobuf 字节与反序列化后的精确 winner。修订
  `a3bffe39e` 后定向 29 项全部通过，含真实 PostgreSQL journal、Native 资源释放、
  物化交换窗口和 AQE 装配。见 `delivery-full-regression-r4-resume.log` 和
  `delivery-r5-control-targeted-r2.log`。
- 最终同源角色包的 Coordinator 模块 `mvn -B -Pnative-runtime,full-regression
  -pl :pangrova-server-coordinator verify` 全部 687 项通过。`e32c32740` 从实际
  PostgreSQL DELETE 的事务中观察组合退役 SQL，断言依赖同一 schema 的已提交记录。
  大注册请求通过 Expect 检查在读取上传前得到 HTTP 413，兼容版本用生产 HTTP 客户端。
  对应三组静态分析与回归共 28 项通过。见 `delivery-full-regression-r10-server.log`
  和 `delivery-r11-server-static.log`。
- 用隔离 JVM 注入临时 FILE 能力密钥，最终包在真实 S3 和本地受治理文件后端分别
  通过 6 和 4 项。前一次联合运行缺少 S3 用例所需密钥，本地套件按仓库配置独立运行。
  见 `delivery-full-regression-r10-file-s3.log` 和 `delivery-full-regression-r11-file-local.log`。

- 联合 Java 续跑的 Kafka CDC、发布目录与关系写入恢复采用独立进程、实际 PostgreSQL
  和对象存储。三类分别通过 7、2、10 项，耗时依次为 1,431、215.7、
  729.3 s。包含复跑时丢失 Worker、可见快照以及 fenced 回执。见
  `delivery-full-regression-r9-integration.log`。

- Standalone 和集成模块联合续跑统计 2,301 项，2 个失败、1 个环境错误和 2 个条件跳过。
  FILE 环境已分后端复验。`deee896df` 核对第 25 个 JNI 入口的真实进程终结方法。
  `55c5b4c24` 修复只输出 ID 时被 Calcite 隐藏的 ANN 排序列。保持原 SQL，
  核对真实下发的 DiskANN 绑定、已发布对象、结果列、条数与最近邻。用
  `-Pnative-runtime,full-regression` 对架构及 DiskANN 重跑 37 项，对向量改写重跑
  3 项，全部通过。见 `delivery-full-regression-r9-integration.log` 和 `delivery-r13-ann-jni.log`。
- 另以 `-Dpangrova.e2e.rest.fixture=true -Dtest=RestCatalogTest` 启动独立 Gravitino
  Iceberg REST 服务。建表及读空表路径通过，带 INSERT 的两项在写入准入处返回后端尚未验证
  整表元数据 CAS。发布写入仍要求该精确合同。两个 Paimon REST 用例缺其服务端点和仓库标识。
  见 `delivery-r13-rest.log`。

Java 定向测试使用下面的命令结构，日志保留各批传入的选择器和 Maven reactor。
Paimon、Shuffle 与 journal 的复现命令如下。

```bash
mvn -B -pl pangrova-connector/pangrova-connector-paimon,pangrova-persistence/pangrova-persistence-query-postgresql,pangrova-shuffle/pangrova-shuffle-service -am \
  -Dtest=PaimonDistributedDeleteCommitTest,JdbcQueryStateJournalIntegrationTest,JdbcWriteCommitJournalInitializationTest,DurableShuffleIntegrationTest,JournalSqlOperationTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
mvn -B -pl pangrova-testing/pangrova-testing-integration-tests -am \
  -Dtest=SpiWiringVerificationTest,ServiceLoaderReachabilityTest,BootstrapReachabilityTest,SqlCompilerSessionIntegrationTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
python3 -m unittest discover -s .pangrova/scripts/tests -p 'test_*.py'
```

### 2026-11-29 跨 Stage 动态过滤

- A9 已验收。独立 Coordinator、双 Worker、双 Shuffle Service、PostgreSQL、MinIO 与 TLS Flight
  使用 `952c6527a` 的同源角色包。测试执行
  `RunFrozenTest org.pangrova.testing.integration.e2e.speculation.RemoteShuffleSqlCoalescingE2ETest`，
  6 项通过，656.584 s。按真实存储类型验证 Iceberg INTEGER/BIGINT 与 Paimon
  BIGINT/INTEGER/SMALLINT/TINYINT，核对重复值、NULL、跨连接器类型转换和收尾。
  Iceberg 不同宽度的对照保持原结果。见 `final-delivery-remote-filter-matrix-r3.log` 和
  `final-delivery-remote-filter-matrix-r4.log`。
- 同源运行 `IndependentLateRuntimeFilterE2ETest` 通过，213.755 s。确认晚到过滤由精确 attempt
  的 Native ACK 接受。输出与排空均正确。实际 probe 行由 10,485,760 降至 8,380,416，
  已发及完成的物理读取均为 15,951,120 字节。该结果仅用于继续运行时接纳过滤，等待门槛沿用有界调度。
  见 `final-delivery-late-runtime-filter-r3.log`。
- `BuildFilterGateTest` 和 `RuntimeFilterRpcIntegrationTest` 共 13 项通过，核对共享 build、
  多个独立组合及真实控制 RPC。另有 21 项双 Worker 物理定向回归验证多键、缺证和晚到路径。
  见 `7e51e135a`、`delivery-filter-shared-stage-r2.log` 和双 Worker 物理计划记录。

### 2026-11-29 Worker 放置接管

- A6 已验收。`8490621ce` 和 `b59ce4b58` 处理同一 Worker incarnation 的较新样本，以及
  派发前预留与已经进入的 attempt。全量续跑中的 Worker 注册表、心跳身份、split 权重和
  task 排空定向套件共 30 项通过。覆盖较旧样本拒绝、预留回滚、重叠负荷与实际释放。
  见 `qualified-coordination-selected.log` 和 `delivery-full-regression-r5-resume.log`。
- `RunFrozenTest org.pangrova.testing.integration.e2e.speculation.IndependentPlacementLoadProbe`
  在 `fdf533c39` 同源独立双 Coordinator、双 Worker、PostgreSQL 与 TLS Flight 上
  通过 1 项，291.344 s。确认真实 Worker 心跳 HTTP 200 且 PostgreSQL 在途数为 1。
  接管方加载两个 Worker，随后新 epoch 的心跳得到认证。实际 Iceberg 扫描放置到空闲的
  `peer-worker-1`，Worker 状态报告为 HTTP 200、客户端读到 43 和 EOF，等待物理排空。
  授权按各自的 Coordinator 和 Worker 身份校验。见
  `final-delivery-independent-placement-transfer-r2.log`。
- split 大小和读成本用上方同源双 Worker 的 Parquet 小宽两组、删除文件、晚到过滤与
  Paimon 远端 manifest 对照复核。阶段采样保留分片枚举、选点和完整 ACK。

### 2026-11-29 对象存储 I/O 与目录撤权

- A8 已验收。`NativeS3ReadEvidenceE2ETest` 两个独立 MinIO 样本分别扫描 128 和 4,096 行。
  已固定的对象长度各省去一个 HEAD，冷读 GET 仍为 639 和 6,651 字节，两个正常
  路径均零 SDK 重试。冷缓存第二个 Range 与首个重叠 249 和 6,259 字节。热读各为
  零 S3 请求，更换租户或目录版本均各做两次请求。错误凭证实际返回 403。
  观测的 HEAD 请求头 738 字节，两个正常 GET 请求头分别 763 和 764 字节。
  传输帧字节不可用。见 `final-delivery-native-s3-wire.log`、
  `final-delivery-native-s3-wire-scaled.log` 及各自的 `http.ndjson`。
- 标准 SQL 的实际远端 Shuffle 观测到批对象 3 次 PUT、3 次 HEAD、2 次 GET，
  GET 响应共 744 字节。另有元数据 GET 3 次、共 1,806 字节，控制 POST 两次、
  共 232 字节，均为 HTTP 200。见 B3 的 `s3.jsonl`。Paimon SDK 的真实 Range GET、
  重试和已经固定的快照另见 Paimon 枚举验收。
- 以 `952c6527a` 同源运行
  `IndependentPublicationDirectoryE2ETest#observesPublishSuspendDropAndNameReuseWithoutLosingAnAdmittedRead`，
  1 项通过，248.717 s。两个 Coordinator 观察同一发布权威，暂停后新读拒绝，
  已受理查询按固定代次返回 41 和 EOF，实际释放旧 pin 后删除并复用名称，
  新代次返回 42。另行验证版本化 MinIO 的 COPY 已受理读与撤权。
  见 `final-delivery-directory-revocation-r3.log` 和 `final-delivery-r2-copy.log`。

### 2026-11-29 连接池、目录锁与 JNI 创建归因

- A4 已验收。以 `952c6527a` 的独立 Coordinator、双 Worker、PostgreSQL、LDAP、
  Iceberg 和 TLS Flight 重跑 `ExecutionPhaseProbe`。21 次常量、三文件求和与排序前二
  全部核对结果、EOF 和排空，正常状态及 Profile 的 journal SELECT 共 0。
  另注入一次 PostgreSQL 目录表真实锁，`pg_stat_activity` 确认为 Lock。
- 单独在本机探测类上叠加 JFR 计时，匹配 Profile 的 63 个精确 task ID。常量、求和和
  排序的 JNI 创建 P50/P95 分别为 0.457/1.111、0.525/2.407、0.510/2.294 毫秒。
  Coordinator Hikari checkout 分别为 0.006/3.625、0.005/3.447、0.005/1.219 毫秒。
  对受阻查询的 11 次 checkout，P50/P95 为 0.005/5.872 毫秒。该查询 Iceberg 命名空间
  检查的 PostgreSQL socket 等待为 922.973 毫秒。锁解除后读回 42，
  从发起计的 EOF 和排空分别为 3.586 与 3.622 秒。
- 一并保留 split 枚举、序列化、绑定、派发和完整 Worker ACK 数据。
  本次细粒度归因与其他构建及回归并行，延迟版本比较使用上方独立窗口的交错对照。
  已量到的连接池与 JNI 创建开销未触发改造门槛。见 `delivery-phase-attribution-r3b.log`、
  `delivery-phase-attribution-summary.txt`、对应的三份 JFR、Profile 和探测源码 SHA。

### 2026-11-29 自适应 Shuffle 偏斜与混合负载

- A10 与 B5 已验收。43 项真实 PostgreSQL 持久交换回归覆盖单侧与双侧拆分、接管、
  精确 producer cohort、已持久化布局回放和复制上界。上方独立 Worker SQL 对照
  覆盖单输入、对齐双输入与三输入连接，核对 FULL/LEFT JOIN、NULL、重复项、精确快照和 EOF。
- `RunFrozenTest org.pangrova.testing.integration.e2e.speculation.RemoteSqlSkewProbe` 在
  `952c6527a` 同源独立 Coordinator、双 Worker、Shuffle Service、PostgreSQL、MinIO
  和 TLS Flight 上通过 1 项，202.446 s。固定 16 个 Parquet 文件、100,000 行，
  99% 同一哈希键，采用默认 256 MiB 阈值。总计实际交换 410,221,440 字节，
  八个 source partition 放置七个下游 task，其中六个来自偏斜拆分。
  读回聚合值 409,700,000。20 个精确 attempt 都有已确认的 Native 退出回执，
  同时发出的四次计数均正确并在偏斜查询排空前完成。全部对象、槽位和查询已排空。
- 该窗口最长 Join task 为 7.271 s，首批、EOF、实际排空分别为 27.334、27.353、
  27.763 s。四个重叠计数的完成区间为 0.423–20.246 s。小载荷先观测到普通合并。
  大载荷在原有 8 通道上限下实际拒绝，复跑为此部署分配每 Worker 3 GiB Native，
  Shuffle Service 384 MiB 在途预算以及每端点 32 个通道。保留原有生产默认值。
  见 `final-delivery-remote-skew-r2.log`、`final-delivery-remote-skew-r8.log` 和
  `final-delivery-remote-skew-r10.log`。

### 2026-11-29 同源 Release Native 与 Flight 复核

- `952c6527a` 以合格的 macOS Arrow Flight 依赖重建。Native SHA-256 为
  `f6528fdafe9737b97b5bdb730cb0601ad71d37de2799106d0a65f6c1871d5747`，1,180 个角色文件
  全部校验通过，包清单 SHA-256 为
  `cc0f138246287ecb786b07eaa333ff9af3b566b05fc38f9e7d42cc31be87c56d`。
  首次 Release 检查中的 Arrow 私有符号来自旧本地依赖。按合格 Flight prefix 重新构建后，
  `python3 pangrova-worker-native/bin/run-native-tests.py --build-dir <qualified-build> -- --parallel 3`
  全部 4,392 项通过，包括 `canonical_flight_package`，444.46 s。
  见 `delivery-native-release-r3-full.log`、`delivery-native-qualified-r4-full.log`、
  `native-qualified-r4-full.xml` 和 `final-delivery-r4-runtime-verification.log`。
- 同一角色包的 `BackpressureE2ETest` 和 `IndependentShuffleServicePressureE2ETest` 共
  4 项通过。8,192 行宽结果实测 75,497,472 字节，首批、EOF、排空分别为 178、517、
  529 ms。真实客户端中断后 42 ms 观测到失败终态和实际排空。双进程 Shuffle Service 两个端点
  继续服务，21 条查询全部排空并释放 MinIO 对象和租户槽位。
  见 `final-delivery-backpressure-r5.log`。
- 用最终角色包复跑相同 SQL 的四段交错窗口。96 条结果、EOF 和排空均正确，
  journal SELECT 为 0、每条查询 journal INSERT 为 2。求和的 Native 读量继续为
  1,464 字节、3 次 payload、6 次 metadata。窗口与构建和全量回归同时运行。
  常量 CLI 完成 P50/P95 从 1,892/2,750 ms 到 2,183/2,987 ms，求和从
  1,980/2,396 ms 到 2,139/3,330 ms。求和排空观测 P95 从 132 ms 到 173 ms，
  常量从 103 ms 到 89 ms。此处记录当前运行下的差异。独立基线窗口列于上方。
  见 `delivery-comparison-qualified-r4-summary.txt`，含首批、EOF、CPU 和内存原始汇总。
- 同一角色包复跑宽批写入用例，核对 2,048 行、精确 fenced receipt、回读及排空，
  1 项通过，56.707 s。见 `final-delivery-wide-write-qualified-r4.log`。
- 同一角色包用 `sql_process_comparison.py` 的独立 JVM 启动器执行本地 Iceberg 文件探针。
  固定输入为 2,048 行，每行含 9,216 字节重复字符串。INSERT 新增 1 个 Parquet 文件
  （6,180 字节）和 3 个元数据文件（13,959 字节）。启用 COW 后删除单行，
  新增 1 个 Parquet 文件（6,261 字节）和 4 个元数据文件（22,655 字节）。
  观察到重写的数据文件字节为原文件的 1.013 倍。两次操作核对精确提交回执、实际排空
  和零租户槽位。JDBC 精确读回 2,047 个存活行，ID 求和 2,097,152。
  文件计数来自操作排空后仓库目录的新增持久文件。见 `delivery-r4-write-file-io.log` 和
  `write-io-r4/iceberg-copy-on-write.csv`。
- MinIO 对象单独用同源角色包的 Paimon SDK 与已核验的可选 `paimon-s3:1.4.1` 探测。
  6 次独立 SDK 提交后逐个盘点新增对象。共 6 个 Parquet 对象（1,950 字节）和
  26 个元数据对象（29,029 字节），完整回读 `[0, 1, 2, 3, 4, 5]`。
  此探针覆盖 SDK 真实 S3 文件和快照，外部暂存回收仍要求实际止写证据。
  见 `delivery-r4-minio-write-inventory.log` 和 `write-io-r4/paimon-minio-objects.csv`。
- 同一角色包复跑 `PersistentTenantOverloadE2ETest` 的真实 COMMIT 确认丢失与即时
  Worker 替换，2 项通过，135.130 s。核对签名回执、旧 Flight 路由和物理排空。
  见 `final-delivery-acceptance-and-replacement-r4.log`。
- 同机加载 GitHub Actions 产出的 Linux amd64 生产镜像。镜像源码
  `3674f983c2accd41f6e35eb2e4d93c175cea10bf` 与 PR 头 `be00d3e55` 的 Git 树一致，
  镜像 ID 为 `sha256:e0e1c599a58b39c7dbee21409fd124d89c80f1e2ae16292b5a81ce7d6f4f7563`。
  `CoordinatorRestartChaosTest` 通过，403.987 s，覆盖真实网络断开、Worker 替换、
  恢复与 TLS Flight。见 `delivery-production-image-chaos-r8.log`。
  [Linux 镜像构建](https://github.com/pangrova-io/pangrova/actions/runs/46184789023)
- 本机插桩首次运行 4,392 项，4,391 项通过。路径别名导致 Abseil 包合同测试失败，
  `29ad2992a` 对实际文件路径作归一化后，Release 和 ASan 中均复跑通过。
  严格日志扫描另发现依赖包中 Folly 和 libc++ 的整数诊断，继续通过仓库的
  `build-darwin-asan-folly.py` 资格化依赖后复跑。见 `delivery-native-asan-qualified-sources.log`、
  原始 `ctest.log` 和 `delivery-native-asan-abseil-recheck.log`。
- B6 已验收。私有 LLVM 17.0.6 下核对 Folly ABI 配置一致，按固定 Folly 和 libc++
  补丁重建并重新链接 ASan Native。新插桩 JNI SHA-256 为
  `62ff6c88cd28e09e49dddf7042a06663c709ab334371e241fa17014faa6c0ca4`。
  用 `run-native-tests.py` 跑写批、位置删除、删除向量、创建与排空、
  Native Flight、Shuffle 和依赖包定向测试。使用 `detect_leaks=0:halt_on_error=1`，
  148 项全部通过，32.86 s，严格日志扫描通过。结合最终 Flight、300 次长稳及同机对照，
  B6 验收齐全。见 `delivery-darwin-qualified-asan-folly.log`、
  `delivery-native-asan-qualified-targeted.log` 和 `native-asan-qualified-targeted.xml`。
- 用相同的插桩二进制及本机选项再执行全量 CTest，`--parallel 4` 下 4,392 项通过，
  584.07 s。仓库 runner 对全量保存的日志扫描通过。见
  `delivery-native-asan-qualified-full.log` 和 `native-asan-qualified-full.xml`。

### 2026-11-29 修复隐藏距离列后的统一包

- `55c5b4c24` 在独立检出中执行 `mvn -B -DskipTests -Pnative-runtime clean install`，
  153 个项目通过。Coordinator、Worker、Native、Shuffle Service 和 CLI 共 1,180 个清单项
  通过 `shasum -a 256 -c runtime.sha256`。清单 SHA-256 为
  `7c3612cc2f4551d34ac9d6b539628a5b928ec24dbee06f0946d814d5c3b1ca60`。
  JNI SHA-256 为 `f6528fdafe9737b97b5bdb730cb0601ad71d37de2799106d0a65f6c1871d5747`。
  见 `delivery-final-r5-build.log`、`delivery-r5-manifest-verified.log`。
- 在 8 核、16 GiB 的同一主机上停止本地构建及集成回归后进行四轮交错对照，每个版本
  各 48 次，两条 SQL 各占一半。常量 CLI 完成 P50/P95 从 1,388/1,479 ms 到
  1,395/1,478 ms，Iceberg 求和从 1,409/1,468 ms 到 1,403/1,530 ms。
  求和的 Flight 首批 P95 从 1.005 ms 到 0.185 ms，EOF 从 1.431 ms 到
  0.285 ms，CLI 退出后的排空观测 P95 从 53.638 ms 到 53.718 ms。
  96 次读取均完成且排空，普通 journal SELECT 为 0，每次查询有两次持久事件 INSERT。
  求和的 Native 读取为 1,464 字节。见 `delivery-r5-isolated-summary.txt` 和
  `delivery-r5-isolated-host.txt`。

- 相同发布包在两个 Worker 上连续完成 300 次查询，每条 SQL 150 次。每条均交付 Flight
  数据和 EOF，取得 Native task 排空证据、1 次原子退役、0 个租户槽位和
  0 次普通 journal SELECT。长稳吞吐为 0.6932 条/秒，常量和求和的 CLI 完成 P95
  分别为 1,451 和 1,464 ms。排空观测 P95 分别为 57 和 56 ms。
  交错对照基线和候选吞吐为 0.6845 和 0.6849 条/秒。见
  `delivery-r5-isolated-soak-summary.txt` 和 `delivery-r5-audit.txt`。

### 2026-11-29 Paimon 暂存目录移动与不完整文件清单

- `790e3885e` 使用 fragment v4，在同一打开的目录中采集已关闭文件和包含目录的身份。
  移走整表或 bucket 目录后，原路径缺失或被另一个目录替换时均保留回收义务。
  恢复原目录后 Linux 实际删除匹配文件。v2 和 v3 可解码，v3 中缺失的路径继续待核实。
- `e1126cc74` 对整批 SDK commit message 的发布文件逐个核对。两个真实 SDK 文件中
  一个缺少观测回执时，两个文件都保留。原有部分删除、重复清理、等长替换和未知提交用例同时运行。
- 在 Darwin arm64、JDK 17 以 `mvn -B -pl :pangrova-connector-paimon -Pstatic-analysis verify`
  验证 372 项，全部通过。Checkstyle 和 SpotBugs 均为零。在 Linux arm64 的
  `eclipse-temurin:17-jre` 容器中，用同一组 Java 类运行 `PaimonDistributedDeleteCommitTest`，
  24 项全部通过。见 `delivery-r6-paimon-full-static.log` 和 `delivery-r6-staging-coverage-linux.log`。

## A 实现工作包与单项验证 {#remaining-work}

| ID | 当前证据 | 剩余工作和关闭条件 |
|---|---|---|
| A11 · WP6 Shuffle 撤权、producer 停止与回收 | 已有读写 lease/window、终态封口、实际晚到对象清扫、双独立服务压力与逐窗口 SQL。存储明确返回 `NoSuchBucket` 时结清该次 PUT 预留 | 远端 PUT 响应未知且对象缺失时，仍需存储权威提供精确请求的终止或拒绝后续写入的证据。当前对象缺失时继续保留预留，等待确切退出 |
| A12 · WP8 写入日志与 CDC 回执 | PostgreSQL、Kafka、Paimon/Iceberg 已验证 Worker 丢失重派、Coordinator 接管、可见快照后确认，宽批已验证实际写入和回读 | `V143` 已退役 redo 的旧回执仅有 CDC 标记，缺少来源代次和区间。需要来源权威提供可核验的重放下界，按精确来源代次和区间回收后续回执。旧回执保留 |
| A13 · WP8 暂存文件与 fenced commit | 同一 Linux 命名空间使用独立租约及 v4 文件和目录身份。目录分离、路径替换、部分删除、重复清理及不完整 SDK 文件清单已验证 | 未上报文件、Native 物理写出和外部根尚缺可验证的写入所有权、实际止写与已发布对象引用证据。仍需在外部存储验证 MinIO 写入退出、未知提交及租约接管后的精确保留集合 |

合格角色包的 Maven 定向回归复核了现有边界。PostgreSQL/MinIO 的三个
`DurableShuffleIntegrationTest` 用例验证明确拒绝和跨重启的晚到对象。两个
`JdbcWriteCommitJournalPostgresTest` 用例验证 redo 退役后回执仍阻止重受理和旧 owner 写入。
`PaimonDistributedDeleteCommitTest#missingStagedObjectReceiptsLeaveCleanupPending` 验证缺少
对象回执时保留回收义务。共 6 项通过，见 `delivery-qualified-authority-boundaries.log`。

## 仍需跑通的专项与设计门槛 {#focused-probes}

- **A11 数据面。** 在远端响应未知时，分别记录实际在途 I/O、对象可见性、写入关闭与存储权威证据。
- **A12/A13 写入和混合负载。** 本地 Iceberg 宽写、COW 和独立 Paimon SDK 在 MinIO 的新增文件见实施记录。继续计量外部根全链路物理写放大和 catalog/commit/journal 锁等待。验证来源重放窗口和受保护对象的清理边界。单列后台 compaction、索引、检索和物化刷新对前台 P95 的影响，检索需保留 recall/Top-K 正确性。

## 运行合同与关闭门槛 {#hard-gates}

1. 正常状态等待、重连和诊断投影零 journal SELECT。显式历史、未知提交和接管限在对应权威边界。正常持久 journal 新事件以单条 INSERT 完成，无独立读回。目录、授权、统计和分片枚举按实际 SQL 与连接器调用分别计数，逐项消除同一权威版本的重复读取。
2. Shuffle 建流、续租、关闭及恢复可访问权威库。数据面 batch/chunk 零同步授权 SQL，生产按有界窗口预留和发布。对象身份、序号、覆盖、摘要、owner epoch 和已接纳 attempt 必须可证明。
3. 从入口到结果区分 ACK、Ready、首末批、EOF、逻辑终态和物理排空。每项发布和实际清理都需要精确身份与证据。旧 owner 不得确认新代次状态，未知目录提交不能推定成功或提前删除。
4. 同一版本交付 Coordinator、Worker、Native、Shuffle Service、CLI、JDBC 和 benchmark。候选使用独立测试 schema 和对象前缀。每条生产路径保留唯一权威入口，删除退役调用、配置和注册后用实际入口复测。协议、JNI、descriptor golden 和模块规则按仓库要求验证。把复测命令、commit、运行环境、原始日志和结果摘要写入此文件或链接到可复核产物。按实际覆盖关闭并移出对应待办。纯更名批次记录声明、运行注册和合同等价证据。

## N4 发布集成与外部插件 {#java-naming}

- 同源 Coordinator、Worker、Native、Shuffle Service 和客户端的包与 Native sanitizer 已复核，
  Linux 生产镜像已通过本机重启回归。收齐 Java 全量续跑和当前 PR 的发布门禁。
- 外部 Java 插件使用新全限定名重编译，与 Coordinator、Worker 同版本部署，并实际验证加载和关键调用。
  待提供外部插件源码及发布产物。本仓独立消费者已通过 ServiceLoader 和真实部署入口。
  [已验收的 61 个类型、22 个包与 11 处保留声明](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#java-naming)

## 交付与回退 {#delivery}

按仓库规定将同一提交集合交付到一个 PR，记录变更清单、提交、复现命令、测试与日志、同机基线和候选的差异。确认主线是否已前进并复测受影响的范围。按仓库 CI 和分支保护完成合并后，从同一版本重建 Coordinator、Worker、Native bundle 和插件，并验证插件加载及关键读写链路。发生回归时按依赖逆序回退受影响的完整提交批次，使用回退后的同一提交重建并复验。

## 单机 Native 构建与验证 {#native-qualification}

一般构建、依赖固定、分层缓存、Lance/Java 夹具和清理按仓库构建规则执行。B6 使用同一提交的本机部署包，校验来源、测试报告和包身份。Release 与本机支持的 sanitizer 分别使用合格产物，按受影响范围运行 CTest 和严格诊断扫描。重建时保留源、工具链、部署目标、库、patch 和二进制的 SHA，记录实际加载的运行时。冷构建仍需实测磁盘和内存容量。

### Darwin LLVM 功能检查与 Folly {#darwin-function}

历史 macOS arm64 LLVM 17.0.6 / Folly v2026.01.05.00 资格结果只适用于实测产物。重做该组合时，使用新输出目录生成私有 LLVM，保留已安装编译器和运行时。验证实际加载、Mach-O `.alt_entry` 和有效调用，要求错误函数调用及堆越界对照能被报告。记录生成的 `build-evidence.json` 和 `canary-evidence.json`。使用私有编译器构建带锁定源码修复的 Folly，仍启用 `FOLLY_LIBRARY_SANITIZE_ADDRESS=ON` 与 `AsanFollyCompat.cmake`。

```sh
python3 pangrova-worker-native/bin/build-darwin-llvm-function-prefix.py \
  --llvm-prefix "$PANGROVA_HOME/llvm" --output "$PANGROVA_HOME/llvm-function-prefix-17.0.6"
python3 pangrova-worker-native/bin/build-darwin-asan-folly.py \
  --folly-source "$VELOX_HOME/deps-download/folly" \
  --compiler-prefix "$PANGROVA_HOME/llvm-function-prefix-17.0.6/toolchain" \
  --prefix-path "$VELOX_HOME/deps-install;$PANGROVA_HOME/homebrew" \
  --openssl-root "$PANGROVA_HOME/homebrew/opt/openssl@3" \
  --output "$PANGROVA_HOME/qualified-asan-folly" --jobs 6
export PANGROVA_ASAN_FOLLY_PREFIX="$PANGROVA_HOME/qualified-asan-folly/install"
```

Native configure 显式传入该 Folly prefix 和匹配插桩的 Protobuf/Abseil。资格证据包括 `FollyIntegerIntentControls.cpp` 的算术对照及完整 Native CTest，严格检查地址、函数类型和整数诊断。现行 macOS gate 使用 `ASAN_OPTIONS=detect_leaks=0:halt_on_error=1`。

### Darwin arm64 TLS 和 LeakSanitizer {#darwin-tls}

若本轮需要资格化 Darwin LeakSanitizer，使用与 LLVM 17.0.6 匹配的 `CC`、`CXX`、`LLVM_CONFIG` 和 CMake 3.28.x，运行 `bash pangrova-worker-native/bin/build-darwin-asan-runtime.sh /new/private/runtime-prefix`。使用私有 runtime 和校验过的 release 源，核对 `otool -L` 与实际加载证据。涉及安装名或签名只处理私有测试产物。

- 在 `detect_leaks=1:halt_on_error=1` 下，用 `DarwinTlsRuntimeControls.cpp` 验证真实 TLS 根、清除根后可检出的 193 字节泄漏、use-after-free 和 heap overflow。模式 0/1 必须正常清理，模式 2–4 必须得到对应诊断，机器的 pthread 最末 key 与校准预期匹配。
- 用 `RuntimeErrorDiagnostic.cpp` 对照异常创建、复制、抛出、重抛和自然退出的线程，在 1、32、4096 次迭代运行模式 0、1、2、3、4、8。留存原 runtime 的对照结果。
- 先通过完整 23 项校准控制，再以该 runtime SHA 和相同源码/依赖完整跑 Native CTest。分别保留 macOS 常规 gate 和额外 LeakSanitizer 运行证据。源码、Lance、ANN 或函数组合变化后重新核验受影响的产物。
