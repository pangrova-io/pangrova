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

基线为 `2225d2d53`，包含主线 `b63549583`。生产候选为 `009dbf934`；上一轮统一部署使用 `e1126cc74`。
同机测试使用 macOS arm64、8 核、16 GiB 内存、JDK 17 和 Docker，角色分别部署。
逐批命令、数据快照、SQL/I/O 计数、故障条件、通过数量与原始日志名保存在
[基线及历次验收记录](https://github.com/pangrova-io/pangrova/blob/0a1679677d1b58ce7a8a17fb6287803b47bf9783/docs/development/execution-backlog.md#L13-L810)。
[命名验收矩阵](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#L378)
记录了 61 个类型、22 个迁移包和 11 处保留声明。

- `e1126cc74` 使用 `mvn -B -DskipTests -Pnative-runtime clean install` 构建 153 个项目。
  五个角色的 1,180 个清单项通过 `shasum -a 256 -c runtime.sha256`，
  清单 SHA-256 为 `6f08a2dfee368b27fecca0de8da87ec53eddeeeed026964841c05b9b1119c3d9`。
  见 `delivery-final-r6-build.log`、`delivery-r6-manifest-verified.log`。
- 在三个 Linux arm64 JVM 中以两个 Docker 卷挂载到同一路径，使用相同的 SDK fragment、
  回执和文件字节。独立卷保留副本，原卷删除暂存文件，重复回收后仍能读到已发布的行。
  见 `separate-volume-r6/{stage,foreign,original}.log`。同一模块 372 项通过，
  Linux 暂存和删除回归 24 项通过。
- 上一候选 `55c5b4c24` 的生产镜像通过独立 Worker 替换与 Coordinator 重启回归，
  1 项，385.503 秒。镜像源树和 SHA 见 `ci-production-image-2771/identity.txt`，
  结果见 `delivery-production-image-chaos-r13.log`。
- `shuffle-inflight-r6/run.sh` 通过 PostgreSQL 16 与 MinIO 验证远端条件 PUT。
  客户端断开时，131,248 个传输字节已有 65,624 个发往 MinIO。第一次 LIST 为空，
  清扫仍保留 1 条预留。放行余下字节后，MinIO 返回 200，读回 131,072 个内容字节与
  预留 UUID 均匹配。两次后续清扫删除对象并结清义务。见
  `shuffle-inflight-r6/run.Det8qWEy/{in-flight,outcome,test.log}`。
- `mixed-index-r6/run.sh` 在 R6 的 128 行、16 维 Iceberg 数据上运行前台点查。
  对照、后台建索引、后台 Native 检索分别采集 28、104、48 个前台样本，P95 为
  247.95、243.73、259.60 ms。8 次索引构建均已发布。24 次检索的前五个 ID 及其顺序
  全部与独立精确计算吻合。此期间同机另有回归作业运行。见 `mixed-index-r6/summary.txt`。
- `mixed-maintenance-r6/run.sh` 做了两轮前台 SUM 对照，共 144 次。无后台任务时
  两轮 P95 分别为 151.91/145.82 ms，后台 compaction 时为 141.22/172.15 ms，
  后台物化刷新时为 147.01/198.92 ms。48 次 compaction 与 48 次刷新均和前台执行重叠。
  每次均核对合并后的文件数（6 变 1）、3,072 行与快照，或核对新发布的物化代次及三行结果。
  共享主机上两轮变化方向相反。第二轮 558 个 PostgreSQL 快照未观察到锁等待，采样周期
  50 ms。见 `mixed-maintenance-r6/{summary.txt,summary-run3.txt,lock-summary.txt}`。
- `cdc-horizon-r6/run.sh` 在独立的 `cp-kafka:7.6.0` 容器中验证可读区间。消费组从
  offset 10 回退到 3 后能重读。截去 7 之前的记录后同一 topic UUID 的区间为
  `[7,12)`，3 被拒绝，7 可读。同名重建后 UUID 改变，offset 从 0 开始。
  生产 `sourceEpoch` 标识流创建实例；V143 回执缺少 broker cluster、topic UUID 和区间。
  见 `cdc-horizon-r6/{observations.txt,findings.txt}`。
- `r6-write-locks/run.sh local` 通过公开 CLI 写入本地 Iceberg。2,048 行宽写新增
  6,180 字节数据、13,955 字节元数据。单行 COW 删除新增 6,261 字节数据、
  22,656 字节元数据。JDBC 回读 2,047 行，SUM 为 2,097,152。
  建表、写入、删除与回读合计 1,030 个 PostgreSQL 活动样本，中位采样间隔约 17 ms，
  覆盖目录、journal 和 commit 活动。采样时未观察到阻塞 PID 或待授予锁。
  见 `r6-write-locks/{io-local.csv,pg-local-summary.txt}`。

- Paimon 两端加载 `paimon-s3:1.4.1` 后，通过 R6 的 CLI 在 MinIO 上变更三次，
  得到快照 1、2、3。2,048 行宽写新增 10,953 字节数据和 4,888 字节非数据对象；
  删除一行新增 10,912 和 5,111 字节。JDBC 回读 2,047 行，SUM 为 2,097,152。
  清单含 1,182 项，SHA-256 为 `f60420826a1040e1c83e78368e881783b12809a33593b2f4fd02c6f813f07394`。
  744 次 MinIO 请求包含独立对象盘点；761 个 PostgreSQL 样本未观察到锁等待。
  见 `r6-write-locks/paimon/try3/{run.sh,io-remote.csv,minio-summary.txt,pg-summary.txt}`。
  原包中使用 Iceberg `S3FileIO` 建目录时报告类缺失，见 `r6-write-locks/run-remote.log`。

- MinIO 的 Paimon 快照 1 已发布后，故障注入拒绝 PostgreSQL 的 COMMITTED 确认。
  同 bucket 的另一个 SDK writer 已准备文件且仍打开。Coordinator 重启并取得新执行任期后
  确认原 fingerprint，JDBC 只读到已发布行。11 个对象的键、长度及 SHA-256 逐一相同，
  包括独立 writer 的未发布文件。见 `r6-write-locks/paimon/recovery-r2/{run.sh,io-remote.csv,before-restart.txt,after-restart.txt}`。
  相同发布包的 `IndependentRelationalWriteRecoveryE2ETest` 10 项全部通过，
  耗时 784.3 秒。见 `delivery-r6-independent-write-recovery.log`。
- `009dbf934` 修复 SDK 另写索引时的回收判断。旧包在 Linux 删除主数据文件后错误返回
  回收完成，两项新增回归均重现。修复后保留整批，真实 Bloom 索引和动态桶索引仍可发布和
  回读。在 macOS 运行 `mvn -B -pl :pangrova-connector-paimon -Pstatic-analysis verify`，
  374 项全部通过，Checkstyle 和 SpotBugs 均为零。Linux arm64 的暂存和删除套件 26/26。
  见 `a13-sidecars/{pre-fix-both-linux.log,fixed-final-mac.log,fixed-linux.log}`。

## A 实现工作包与单项验证 {#remaining-work}

| ID | 当前证据 | 剩余工作和关闭条件 |
|---|---|---|
| A11 · WP6 Shuffle 撤权、producer 停止与回收 | 已有读写 lease/window、终态封口、实际晚到对象清扫、双独立服务压力与逐窗口 SQL。存储明确返回 `NoSuchBucket` 时结清该次 PUT 预留 | 远端 PUT 响应未知且对象缺失时，仍需存储权威提供精确请求的终止或拒绝后续写入的证据。当前对象缺失时继续保留预留，等待确切退出 |
| A12 · WP8 写入日志与 CDC 回执 | PostgreSQL、Kafka、Paimon/Iceberg 已验证 Worker 丢失重派、Coordinator 接管、可见快照后确认，宽批已验证实际写入和回读 | `V143` 已退役 redo 的旧回执仅有 CDC 标记，缺少来源代次和区间。需要来源权威提供可核验的重放下界，按精确来源代次和区间回收后续回执。旧回执保留 |
| A13 · WP8 暂存文件与 fenced commit | 同一 Linux 命名空间使用独立租约及 v4 文件和目录身份。目录分离、路径替换、部分删除、重复清理及不完整 SDK 文件清单已验证 | 未上报文件、Native 物理写出和外部根尚缺可验证的写入所有权、实际止写与已发布对象引用证据。仍需核验未上报的 MinIO PUT、存储端永久止写及清理租约接管后的受保护对象集合 |

合格角色包的 Maven 定向回归复核了现有边界。PostgreSQL/MinIO 的三个
`DurableShuffleIntegrationTest` 用例验证明确拒绝和跨重启的晚到对象。两个
`JdbcWriteCommitJournalPostgresTest` 用例验证 redo 退役后回执仍阻止重受理和旧 owner 写入。
`PaimonDistributedDeleteCommitTest#missingStagedObjectReceiptsLeaveCleanupPending` 验证缺少
对象回执时保留回收义务。共 6 项通过，见 `delivery-qualified-authority-boundaries.log`。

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
