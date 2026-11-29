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
| A11 · WP6 Shuffle 撤权、producer 停止与回收 | 已有读写 lease/window、终态封口、实际晚到对象清扫、双独立服务压力与逐窗口 SQL。存储明确返回 `NoSuchBucket`、`412 PreconditionFailed` 或 `409 ConditionalRequestConflict` 时结清该次 PUT 预留，重放需核对已有内容 | 部署只提供标准 S3 数据面。单次 PUT 回复丢失且对象缺失时保留该 UUID 的预留；空 LIST 或进程退出无法证明远端请求已终止。存储晚到的对象可在精确比对后清扫，永久缺失的结果仍无法证明物理排空 |
| A12 · WP8 写入日志与 CDC 回执 | PostgreSQL、Kafka、Paimon/Iceberg 已验证 Worker 丢失重派、Coordinator 接管、可见快照后确认，宽批已验证实际写入和回读。V157 精简回执在 redo 退役后仍可恢复已提交区间 | `V143` 已退役 redo 的旧回执仅有 CDC 标记，缺少来源代次和区间。需要来源权威提供可核验的重放下界，按精确来源代次和区间回收后续回执。旧回执保留 |
| A13 · WP8 暂存文件与 fenced commit | 同一 Linux 命名空间使用独立租约及 v4 文件和目录身份。目录分离、路径替换、部分删除、重复清理及不完整 SDK 文件清单已验证。V156 在派发前登记精确物理文件分配，两次 attempt 的记录均跨任务退役存续 | 对未上报 PUT 和外部根，需存储端证明对象代次、写入归属及止写，并在租约接管时核验受保护版本。managed-source Lance 的新写入需将原 PUT 的精确版本贯穿登记、准备与删除，并实测替换版本及删除标记仍保留 |

## N4 发布集成与外部插件 {#java-naming}

- 在最终源码提交上复跑 Java 全量、八个独立 Native owner JVM 及 PR 发布门禁。
- 外部 Java 插件使用新全限定名重编译，与 Coordinator、Worker 同版本部署，并实际验证加载和关键调用。
  待提供外部插件源码及发布产物。

## 实施记录 {#implementation-evidence}

基线 `2225d2d53` 含主线 `b63549583`。主机为 macOS arm64，8 核、16 GiB 内存，使用
JDK 17、Docker、PostgreSQL 16 和 MinIO。历次命令、日志名、数据快照、SQL 计数、
阶段时延、故障条件及结果可在以下固定版本复核。

- [冻结基线、A1–A10、B1–B8 与 Native 构建](https://github.com/pangrova-io/pangrova/blob/0a1679677d1b58ce7a8a17fb6287803b47bf9783/docs/development/execution-backlog.md#L13-L810)
- [61 个类型、22 个旧包和 11 处保留声明的逐项矩阵](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#L378)
- [混合负载、Kafka 重放下界、写放大及 SDK 索引回归](https://github.com/pangrova-io/pangrova/blob/a0e4990ace754aecee77758ee5918add55ef84a7/docs/development/execution-backlog.md#L13-L79)

以下记录按验证所用的源码提交区分。角色包与同机回归冻结在 `79c839d88`。版本化 Shuffle 修复见后续独立提交。同机时延与长稳记录按各行所列候选区分。

| 验收 | 实测 |
|---|---|
| Shuffle 枚举归属 | `99a38cdb5` 的全量 Java 门禁发现条件写结果枚举位于存储接口内部。`79c839d88` 将该声明及全部消费者迁入 Shuffle Service 的 `server.enums` 包。相同架构门禁由失败变为通过，Shuffle Service 13 个测试类共 88 项全部通过。见 `r12-shuffle-enum/{original,fixed,shuffle}.log`。 |
| Shuffle 精确条件冲突 | `a61bd36aa` 只把具有匹配 S3 错误码的拒绝视为该次 PUT 已终止，未知 409/412 保留预留。真实 AWS SDK 与 HTTP 协议夹具的原版有 5 项失败，修复后定向 9/9 通过。真实 MinIO 覆盖 412 和缺桶。整个 Shuffle Service 共 100/100 项通过，Checkstyle、SpotBugs 均为零。见 `a11-conditional-conflict/{red,green,module-full-static}.log`。 |
| 版本化 Shuffle 物理回收 | `636975f57` 修复版本化和暂停版本控制的桶中，按 key 删除后仍遗留旧版本的问题。真实 PostgreSQL 与 MinIO 验证同 key 跨页、带保留锁的单项失败、释放后重试及隐藏 manifest 的精确版本回执。只处理已封口且授权独占的前缀。未知 PUT 保留自己的预留。见 `a11-version-drain/{red,first-green,exact-version-green}.log`。 |
| R12 无容器模块回归 | 13 个模块用 `-Pfull-regression verify` 实际运行 2,516 项，失败、错误、跳过均为零，覆盖 Common、协议、解析器、查询、HTTP/CLI/JDBC 客户端、Scheduler API、安全和 CDC。原始报告共 357 份。另跑 Scheduler policy 65 项、内建策略 3 项、Coordinator control 2,311 项。这 2,379 项零跳过，与前 13 模块无重复；依赖真实容器的 58 个测试类保留待验。见 `r12-offline-units-summary.tsv` 及 `r12-offline-owning/{summary,suites}.tsv`。 |
| R12 其余生产模块单测 | 审计另外 109 个模块，在 99 个模块执行 Maven 验证。966 个已选测试类共 7,014 项，其中 7,013 项在标准选择中通过；TPC-DS 生成用例使用仓内开关单独实跑，31 份计划与仓内文件逐字节相同。另有 301 个测试类依赖容器、Native 或专属验收配置。见 `r12-offline-production/{result.md,summary.tsv,classes.tsv}`。 |
| R12 仓内 SPI 消费者 | 独立消费者只依赖 3 个发布 JAR，以 JDK 17 重新编译。Coordinator、Worker 两个独立 JVM 通过插件目录及 ServiceLoader 各加载 3 个 API v2 工厂。Coordinator 使用真实 Paimon SDK 创建命名空间，Worker 重开相同仓库验证可见，另有 4 条缺配置或 provider 的失败诊断。见 `r12-n4-downstream/{identity.txt,artifacts.tsv,coordinator.log,worker.log}`。 |
| R12 独立 Native JVM | Native AI 在独立 Maven checkout 运行 1/1；Docker 恢复后，另外七组分别在新 JVM 运行，共 19/19，零跳过、终止和失败。涵盖 Worker 启动、真实 Shuffle、集群成员、版本化 COPY 和本地文件。见 `r12-isolated-owners/xml/owners/NativeAiFailureProjectionRegistrationTest/` 与 `probe-r12-isolated-owners.py`、`r12-targeted-owner-dir.txt` 指向的逐组记录。 |
| Lance 旧清理回执 | R12 的实际 Native 工具删除了大小相同、inode 已替换的文件。`ef22ed0f9` 保留缺写入代次的旧条目，并阻止旧 DELETING 回执登记物理释放。使用新链接的 Native 工具、实际 PostgreSQL、Worker 和 Coordinator 运行 8/8 项，零跳过。见 `a13-lance-generations/{frozen-local-swap,build-native,link-fixture,pg-worker-focus}.log`。 |
| R12 Native 与角色包 | `79c839d88` 同源构建 153 个项目，1,180 个部署文件全部匹配 SHA-256 清单 `d5ee159b1026f40b90f76000403a091fa2ec60751d267321e06220781f44c31f`。Native 源、工具链、依赖和 JNI 与 R11 相同。用 R12 角色包、148 项迁移和独立夹具重跑 Release 与 ASan，各通过 4,392/4,392，分别用时 243.84 秒和 693.19 秒。两套逐例日志均通过严格扫描。见 `delivery-r12-native/{release,asan}/accepted.txt`。 |
| R12 Linux 生产镜像重启 | CI run `46232025402` 的 amd64 镜像与 R12 源码树一致。首次加载时 Docker 数据盘转为只读，随后确认本机镜像缓存中的 JDK 模块文件缺少 2,019,756 字节。按双层摘要重新加载同一官方镜像后，原入口的 `CoordinatorRestartChaosTest` 在 338.101 秒内实际通过 1/1，无跳过。40 个镜像身份、20 个卷和 3 个已有容器在恢复前后逐项一致。见 `ci-production-image-79c8/jre-diagnosis-1/{result.md,canonical-restart-r12-repaired.log}`。 |
| R12 交错基线对照 | 同一主机按基线、候选、候选、基线运行 96 条查询。常量 CLI 完成 P95 从 1,517.920 ms 变为 1,534.812 ms；Iceberg 求和 CLI 完成 P50/P95 从 1,478.467/1,540.068 ms 变为 1,455.722/1,514.876 ms。求和 Flight 首批 P95 从 0.127 ms 变为 0.100 ms，EOF P95 从 0.223 ms 变为 0.161 ms，CLI 退出后的排空观测 P95 从 58.501 ms 变为 56.741 ms。两版每次均有 2 次 journal INSERT、0 次普通 journal SELECT。见 `delivery-r12-isolated-summary.txt` 和 `delivery-r12-jfr-summary.txt`。 |
| R12 长稳与物理排空 | 候选连续运行常量和 Iceberg 求和各 150 次。300 个查询均交付最后一批和 EOF，完成原子退役，最终租户槽位归零。每次 0 次普通 journal SELECT、2 次 INSERT。实测吞吐 0.6602 条/秒。Coordinator 与两个 Worker 的峰值 RSS 分别为 438.28、279.28、296.70 MiB，进程 CPU 时间增量为 21.33、8.03、6.78 秒。见 `delivery-r12-{audit,isolated-soak-summary}.txt`。 |
| R12 B1–B8 补充负载 | 八项均通过。目录锁与慢读重叠时，24/24 前台查询排空，普通 journal SELECT 为零。真实倾斜 Shuffle 传输 410,219,424 字节，20 个 attempt 均释放。8 次索引构建后的 24 次查询与精确前五名和顺序一致。压实、物化视图刷新各有 24 次前台查询与后台操作实际重叠。Paimon 外部根宽写删除后回读 2,047 行、SUM 为 2,097,152，633 次数据库采样未见锁等待。见 `r12-b-matrix/summary.tsv`。 |

早期候选的暂存文件、Shuffle 在途写、CDC 回执、Worker 重派、物理分配跨退役和 Native 验收数据，见[逐批命令和实测结果](https://github.com/pangrova-io/pangrova/blob/99a38cdb56370c683cc5c1df83e33ac019a01fb9/docs/development/execution-backlog.md#implementation-evidence)。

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
