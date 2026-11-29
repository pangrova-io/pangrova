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

- 收齐最终候选的 Java 全量回归、八个独立 Native owner JVM 和 PR 发布门禁。全量架构测试发现 Shuffle 条件写结果枚举需要迁入所属模块的枚举包。
- 外部 Java 插件使用新全限定名重编译，与 Coordinator、Worker 同版本部署，并实际验证加载和关键调用。
  待提供外部插件源码及发布产物。本仓独立消费者已通过 ServiceLoader 和真实部署入口。

## 实施记录 {#implementation-evidence}

基线 `2225d2d53` 含主线 `b63549583`。主机为 macOS arm64，8 核、16 GiB 内存，使用
JDK 17、Docker、PostgreSQL 16 和 MinIO。历次命令、日志名、数据快照、SQL 计数、
阶段时延、故障条件及结果可在以下固定版本复核。

- [冻结基线、A1–A10、B1–B8 与 Native 构建](https://github.com/pangrova-io/pangrova/blob/0a1679677d1b58ce7a8a17fb6287803b47bf9783/docs/development/execution-backlog.md#L13-L810)
- [61 个类型、22 个旧包和 11 处保留声明的逐项矩阵](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#L378)
- [混合负载、Kafka 重放下界、写放大及 SDK 索引回归](https://github.com/pangrova-io/pangrova/blob/a0e4990ace754aecee77758ee5918add55ef84a7/docs/development/execution-backlog.md#L13-L79)

以下记录按验证所用的源码提交区分。以下统一验收使用 `99a38cdb5`。与 `712c6eb0d` 相比，变更限于 Native 测试临时目录及实施记录。

| 验收 | 实测 |
|---|---|
| 当前候选 Native 与角色包 | `99a38cdb5` 同源构建 153 个 Maven 项目，1,180 个部署文件的 SHA-256 均匹配清单 `603999c99858c5215bb41f500458b081448dd7ad69650eba67d753fcf86692bc`。Release 和 ASan 各通过 4,392/4,392 项，分别用时 235.22 秒和 685.90 秒。ASan 在同一个完整测试程序中运行 4,386 项 GTest，另有 6 项仓库控制，通过逐例严格扫描。跨进程临时目录争用复现通过 120/120。详见 `delivery-r11-native-{release,asan-full}-scan.log` 和 `delivery-r11-native-asan-full-link-inputs.tsv`。 |
| Linux 生产镜像重启 | CI run `46226387592` 生成的 amd64 镜像 `sha256:5b8b7df962a7b4bfba39485b679283ddcf47d6e796da4df29cab941854f5d135` 与本地候选源码树一致。运行 `CoordinatorRestartChaosTest`，实际完成 1/1 项，用时 324.762 秒，跳过、中止和失败均为零。见 `delivery-production-image-chaos-r19.log`。 |
| 交错基线对照 | 同一主机按基线、候选、候选、基线运行 96 条查询。Iceberg 求和的 CLI 完成 P50/P95 从 1,461.633/1,527.073 ms 变为 1,446.717/1,513.957 ms；Flight 首批 P95 从 0.138 ms 变为 0.362 ms，EOF P95 从 0.274 ms 变为 0.462 ms，CLI 退出后的排空观测 P95 从 59.090 ms 变为 56.216 ms。两版每次均有 2 次 journal INSERT、0 次普通 journal SELECT。见 `delivery-r11-isolated-summary.txt` 和 `delivery-r11-jfr-summary.txt`。 |
| 长稳与物理排空 | 候选连续运行常量和 Iceberg 求和各 150 次。300 个查询均交付最后一批和 EOF，完成原子退役，最终租户槽位归零。每次 0 次普通 journal SELECT、2 次 INSERT。实测吞吐 0.6631 条/秒，Coordinator 与两台 Worker 峰值 RSS 分别为 437.67、264.92、290.83 MiB。见 `delivery-r11-{audit,isolated-soak-summary}.txt`。 |
| B1–B8 补充负载 | 八个补充场景全部通过。真实倾斜 Shuffle 传输 410,222,016 字节、释放 20 个任务。8 次索引构建后的 24 次精确前五名与顺序一致。压实、物化视图刷新各有 24 次前台查询与后台操作实际重叠。Paimon 外部根宽写删除后回读 2,047 行、SUM 为 2,097,152，646 次数据库采样未见锁等待。见 `r11-b-matrix/summary.tsv`。 |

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
