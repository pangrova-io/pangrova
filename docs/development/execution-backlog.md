---
title: "Pangrova 执行链路与代码命名实施计划"
description: "Pangrova 查询与写入优化、Java 类型和包更名及单机验收计划"
---

# Pangrova 执行链路与代码命名实施计划

当前待办为 A11–A13 的存储与重放权威，以及 N4 发布集成。
工程实施统一归入 [PR #127](https://github.com/pangrova-io/pangrova/pull/127)。
独立回归、故障注入、性能测量和 Native 构建并行。同一协议、持久化权威或部署包的变更按依赖集成。
每项达到关闭条件后即移出待办，相关提交、命令和结果通过实施记录和 PR 复核。

## A 实现工作包与单项验证 {#remaining-work}

| ID | 当前证据 | 剩余工作和关闭条件 |
|---|---|---|
| A11 · WP6 Shuffle 撤权、producer 停止与回收 | 已有读写 lease/window、终态封口、实际晚到对象清扫、双独立服务压力与逐窗口 SQL。存储明确返回 `NoSuchBucket` 或 `412 PreconditionFailed` 时结清该次 PUT 预留，重放需核对已有内容 | 远端 PUT 响应未知且对象缺失时，仍需存储权威提供精确请求的终止或拒绝后续写入的证据。当前对象缺失时继续保留预留，等待确切退出 |
| A12 · WP8 写入日志与 CDC 回执 | PostgreSQL、Kafka、Paimon/Iceberg 已验证 Worker 丢失重派、Coordinator 接管、可见快照后确认，宽批已验证实际写入和回读。V157 精简回执在 redo 退役后仍可恢复已提交区间 | `V143` 已退役 redo 的旧回执仅有 CDC 标记，缺少来源代次和区间。需要来源权威提供可核验的重放下界，按精确来源代次和区间回收后续回执。旧回执保留 |
| A13 · WP8 暂存文件与 fenced commit | 同一 Linux 命名空间使用独立租约及 v4 文件和目录身份。目录分离、路径替换、部分删除、重复清理及不完整 SDK 文件清单已验证。V156 在派发前登记精确物理文件分配，两次 attempt 的记录均跨任务退役存续 | 对未上报 PUT 和外部根，仍需存储端证明实际对象代次、写入归属及止写，并在清理租约接管时由目录权威核验受保护版本 |

## N4 发布集成与外部插件 {#java-naming}

- 收齐最终候选的 Java 全量回归、八个独立 Native owner JVM、Linux 生产镜像重启回归和 PR 发布门禁。
- 外部 Java 插件使用新全限定名重编译，与 Coordinator、Worker 同版本部署，并实际验证加载和关键调用。
  待提供外部插件源码及发布产物。本仓独立消费者已通过 ServiceLoader 和真实部署入口。

## 实施记录 {#implementation-evidence}

基线 `2225d2d53` 含主线 `b63549583`。主机为 macOS arm64，8 核、16 GiB 内存，使用
JDK 17、Docker、PostgreSQL 16 和 MinIO。历次命令、日志名、数据快照、SQL 计数、
阶段时延、故障条件及结果可在以下固定版本复核。

- [冻结基线、A1–A10、B1–B8 与 Native 构建](https://github.com/pangrova-io/pangrova/blob/0a1679677d1b58ce7a8a17fb6287803b47bf9783/docs/development/execution-backlog.md#L13-L810)
- [61 个类型、22 个旧包和 11 处保留声明的逐项矩阵](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#L378)
- [混合负载、Kafka 重放下界、写放大及 SDK 索引回归](https://github.com/pangrova-io/pangrova/blob/a0e4990ace754aecee77758ee5918add55ef84a7/docs/development/execution-backlog.md#L13-L79)

以下记录按验证所用的源码提交区分。当前统一验收候选为 `712c6eb0d`。

| 验收 | 实测 |
|---|---|
| 同源角色包、协议与命名 | `mvn -B -DskipTests -Pnative-runtime clean install` 构建 153 个项目。1,180 个文件通过 SHA-256 校验，清单为 `110509c897757edf194d9ab4786d22d6bb61c2d5c908904ed326f75b7e139c5c`。61/22/11、模块清单、canonical v2 descriptor 及 244 项工具回归通过。见 `delivery-r7-{manifest-verified,naming,module-manifest,descriptor,tooling}.log`。 |
| Paimon 暂存回收 | macOS 模块 374/374，Linux 暂存和删除 26/26。跨卷复核中，同 URI、同字节的另一对象保留；原卷回收可重试，已发布行仍可读。见 `a13-sidecars/{fixed-final-mac,fixed-linux}.log` 和 `separate-volume-r7/run.sh`。 |
| Shuffle 在途写入 | `shuffle-inflight-r7/run.sh` 在发送一半 PUT 字节后断开客户端，第一次空 LIST 后仍保留预留。MinIO 完成后核对 UUID 和 131,072 个字节，再清扫结清。 |
| MinIO 外部根宽写 | 两端加入同版本 `paimon-s3:1.4.1` 的清单含 1,182 项，摘要 `b4eed47aecc8b43fca9e8758e657097feb22eac3bc302a88362415b10982a313`。2,048 行宽写新增 10,953 字节数据和 4,882 字节元数据；单行删除新增 10,912 和 5,112 字节。JDBC 回读 2,047 行，SUM 为 2,097,152。744 次 MinIO 请求含独立盘点；723 个 PostgreSQL 样本未观察到锁等待。见 `r7-write-locks/paimon/try3/{io-remote.csv,pg-summary.txt}`。 |
| 快照发布后确认丢失 | PostgreSQL 拒绝确认后，新 Coordinator 以新任期确认原提交指纹。11 个对象的键、长度和 SHA-256 全部相同，包括另一 SDK writer 的未发布文件。见 `r7-write-locks/paimon/recovery-r2/verified-summary.txt`。 |
| Worker 报告未送达 | 持住 FINISHED 回执并终止进程，替补 Worker 发布 8,053,064 行。解码两个真实 attempt 的 SDK 片段，未入快照的 8,335,346 字节文件和已发布的 8,332,915 字节文件都与对象盘点一致。见 `r7-write-locks/paimon/worker-loss/verified-attempts.txt`。 |
| Paimon Native 物理写 | 两端提供 Paimon Lance/S3 插件，任务获 64 MiB spill 和对象写额度。两个 PHYSICAL 写实际生成各 642 字节的 `.lance` 对象，片段 SHA-256、LANC footer、快照文件与公开 JDBC 回读一致。确认失败后新 Coordinator 确认同一 fingerprint，18 个对象的内容完整保留。原候选在 Worker 未交付报告时连续拒绝替补派发。见 `r7-write-locks/paimon/{native-configured/verified-summary.txt,native-worker-loss/RESULTS.txt}`。 |
| Native 替补写入 | `46c4745f8` 从同一源构建角色包，1,180 项清单 SHA-256 为 `a4ccb504335b97647cc1faf072519e783af5733d97b3a322344654a84b683591`；含可选 Paimon S3/Lance 插件的 1,186 项清单为 `92ec124ab8a8b975c8b82e8ff0a460d408532d50a035c3281ff715fdd5e561c4`。运行 `run-new-candidate.py --source "$source" --runtime "$roles" --native "$jni" --output "$evidence"`。在 FINISHED 送达前终止原 Worker，解码两个 Worker 的实际派发与片段。两个不同 attempt 的 Lance 文件各 3,591 字节，SHA-256 不同。快照 1 仅引用替补文件，JDBC 验证 81 行。未上报文件仍在 MinIO。见 `r8-native-worker-replacement/{identity.txt,verified-attempts.txt,io-remote.csv,after-publication.txt}`。 |
| Native 与同源角色包 | `ddef3c6f2` 构建 153 个项目；部署清单 1,180 项全部匹配 SHA-256，清单摘要 `0d302a6855ce9de1085488b6c08defeb7414cb99aafd5aa4149e67836d77a88f`。1,497 个源码 blob 与已测 Native 输入一致，classifier 内 JNI SHA-256 为 `f6528fdafe9737b97b5bdb730cb0601ad71d37de2799106d0a65f6c1871d5747`。Release 与 ASan CTest 分别为 4,392/4,392（281.43 秒、758.53 秒）。ASan 原合格程序执行 4,376 项，修复后的独立测试程序执行 10 项 ANN，另有 6 项仓库控制；逐项核对 ID、参数及严格诊断。见 `delivery-r9-native-accepted.txt`、`delivery-r9-native-inputs.tsv` 和 `delivery-r8-native-{release,asan}-scan.log`。 |
| Shuffle 条件拒绝 | `ddef3c6f2` 在真实 PostgreSQL、MinIO 运行 `DurableShuffleIntegrationTest#rejectedConditionalPutReleasesTheWindowWhenExistingBytesDiffer`。旧版误留 1 条预留。修复后，已有不同内容原样保留，发布清单仍为空，预留归零；以相同内容重放后只发布 1 个批次。见 `r9-conditional-shuffle/{original,final}/test.log`。 |
| CDC 区间缩短 | `696257c29` 的 `CdcRangeIngestorTest` 对比旧版 6/7 与修复后 7/7。空轮询后的日志末端 10 无法支持派发区间 [10,14)，Worker 返回来源不可用。同名 Kafka topic 重建后末端由 7 降至 0，真实 Worker 拒绝该批次，PostgreSQL 两个分区的 offset 均停在 6。见 `a12-provider-audit/{before,after,live}.log`。 |
| 重派上下文 | Scheduler 与 Coordinator 的 owning suite 通过 76 + 2,460 项。初次静态扫描发现可变 tracker 引用，`64ab65c5a` 只保留只读查询函数。两个模块复扫 Checkstyle、SpotBugs 均为零，重派定向再过 44/44。见 `owners-static-{final,readonly}.log`。 |
| CDC 删除回执与 offset | `712c6eb0d` 的 153 个项目构建完成，角色包 1,180 项全部匹配清单 `908a431bc92c8776afff30d381cd88ea1c72d2df4907c4c4a318a62702ec7834`。V157 的 PostgreSQL 23 项、内存 5 项通过。独立 MAINTENANCE、Kafka、PostgreSQL、Paimon 运行 105 秒：DELETE 已提交、offset 仍为 2 时显式清理 redo，重启后从精简回执推进到 3。指纹和 DELETE 快照一致，Paimon 表为空且只新增一次快照。在 384 条回执、32 个流的样本中，checkpoint 查找使用新索引，读取 4 个缓存页。见 `a12-v157/{postgres-final,memory,index,maintenance-r10}.log`。 |
| Shuffle 丢失拒绝回复 | `ddef3c6f2` 对真实 MinIO 发出一次 PUT（131,248 个线上字节），中继扣住远端 `404 NoSuchBucket` 回包。调用方仅收到连接失败。新 Shuffle Service 的三个空对象清单和三次清扫均保留原 UUID 对应的一条预留。结合晚到写入，普通数据面无法凭空清单判定终局。见 `r9-shuffle-lost-rejection/run.KWA5vVo2/{storage.json,test.log}`。 |
| 物理分配跨退役核对 | `712c6eb0d` 同源角色加可选插件的 1,186 项清单摘要为 `b3e24beb2a6575cf4e54c57e83bf7ee5ba7bf77358b211cbc77b292239de89a0`。持住 FINISHED，杀原 Worker，替补写入；快照 1 仅读取替补的 81 行。两个 3,591 字节对象均与实际派发匹配，原 task journal 从 2 行退役至 0，两个精确分配仍可读。`pg_stat_statements.track=all` 分开记录 2 次 fenced SCHEDULED INSERT、2 次内部历史查验、2 次退役归档和 0 次顶层业务 journal SELECT，观察者单列。见 `r10-native-worker-replacement/{io-remote.csv,task-journal-retired-counts.txt,after-retirement-sql-counts.txt,probe-and-results.sha256}`。 |

## 运行合同与关闭门槛 {#hard-gates}

1. 正常状态等待、重连和诊断投影零 journal SELECT。显式历史、未知提交和接管限在对应权威边界。正常持久 journal 新事件以单条 INSERT 完成，无独立读回。目录、授权、统计和分片枚举按实际 SQL 与连接器调用分别计数，逐项消除同一权威版本的重复读取。
2. Shuffle 建流、续租、关闭及恢复可访问权威库。数据面 batch/chunk 零同步授权 SQL，生产按有界窗口预留和发布。对象身份、序号、覆盖、摘要、owner epoch 和已接纳 attempt 必须可证明。
3. 从入口到结果区分 ACK、Ready、首末批、EOF、逻辑终态和物理排空。每项发布和实际清理都需要精确身份与证据。旧 owner 不得确认新代次状态，未知目录提交不能推定成功或提前删除。
4. 同一版本交付 Coordinator、Worker、Native、Shuffle Service、CLI、JDBC 和 benchmark。候选使用独立测试 schema 和对象前缀。每条生产路径保留唯一权威入口，删除退役调用、配置和注册后用实际入口复测。协议、JNI、descriptor golden 和模块规则按仓库要求验证。把复测命令、commit、运行环境、原始日志和结果摘要写入此文件或链接到可复核产物。按实际覆盖关闭并移出对应待办。纯更名批次记录声明、运行注册和合同等价证据。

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
