---
title: "Pangrova 执行链路与代码命名实施计划"
description: "Pangrova 查询与写入优化、Java 类型和包更名及单机验收计划"
---

# Pangrova 执行链路与代码命名实施计划

## 剩余同机验收 {#remaining-work}

- 归档和核对实际执行方法。
- 复跑慢速 Native 读取、目录阻塞、Shuffle 倾斜、索引检索、后台维护、宽表写入，采集 JFR，核对 CLI 的基线和候选对照，核对客户端首末行、EOF 和确认排空的交错对照，完成 300 次长稳及 SQL、I/O、CPU 和内存汇总。
- 使用同源 Linux 发布镜像在本机 Docker 验证 Coordinator 重启、Worker 替换和物理资源释放。

## 实施记录 {#implementation-evidence}

2026-11-29 21:06 CST 的同机验收记录。首轮全量回归退出码 1，已报告 17,068 例，失败 0，错误 1，跳过 3。独立 JVM 已通过 8/8 组，补充场景已通过 2/8 项。保留原始 MinIO 就绪探针 EOF。对应测试类在隔离环境复验 9/9 通过。原参数单独复验 1/1 通过。原始连接由哪一端关闭未能从日志判定。首轮 153 个项目中 152 个通过，集成测试项目的独立复验覆盖已核对。 同源 Linux 镜像已构建。

基线 `2225d2d53` 含主线 `b63549583`。主机为 macOS arm64，8 核、16 GiB 内存，使用
JDK 17、Docker、PostgreSQL 16 和 MinIO。历次命令、日志名、数据快照、SQL 计数、
阶段时延、故障条件及结果可在以下固定版本复核。

- [冻结基线、A1–A10、B1–B8 与 Native 构建](https://github.com/pangrova-io/pangrova/blob/0a1679677d1b58ce7a8a17fb6287803b47bf9783/docs/development/execution-backlog.md#L13-L810)
- [61 个类型、22 个旧包和 11 处保留声明的逐项矩阵](https://github.com/pangrova-io/pangrova/blob/62eb27a06f4839783a953fcf75c5a70f2fc2e01b/docs/development/execution-backlog.md#L378)
- [混合负载、Kafka 重放下界、写放大及 SDK 索引回归](https://github.com/pangrova-io/pangrova/blob/a0e4990ace754aecee77758ee5918add55ef84a7/docs/development/execution-backlog.md#L13-L79)
- [R12 的八组独立 JVM、Linux 重启、性能与排空，以及后续 Shuffle 和 Lance 修复记录](https://github.com/pangrova-io/pangrova/blob/57db60aa82ee37d34a9ef5818c26906340eac576/docs/development/execution-backlog.md#implementation-evidence)

Lance 的版本化 S3 清理在 `beeb50077`、`7220d2c58` 接通原 PUT 版本、Worker、协议与 PostgreSQL。新增的
`VersionedLanceCleanupIntegrationTest` 以实际 MinIO 和 PostgreSQL 运行，R12 Worker 的写回执缺版本而失败。
同一用例在新 Worker 上 1/1 通过。错代次回执和保留锁均保持待清理，解除保留后仅旧版本消失，同内容替换与删除标记均保留。
丢失第一次删除回执后重试，最终读取的已发布数据为 7、11。命令为 `check-versioned.sh`；
原始结果在 `a13-lance-generations/versioned-wire-original.GX6DQZyy/run.log` 和
`a13-lance-generations/versioned-positive.Mq3kdaTN/run.log`。Rust SDK 精确删除另以 MinIO 验证 PUT 与 multipart complete 返回的两个版本。

最终代码候选 `257fd9f1f` 已构建 153 个 Maven 项目，并逐项校验 1,180 个角色包文件。命名矩阵、descriptor、245 项工具测试及仓内插件双进程加载通过。同机 Release 和 ASan 各通过 4,392/4,392 项，零跳过。Lance 修订用例验证原暂存文件的摘要和长度，并在移开暂存文件后从已发布快照恢复。完整记录为 `delivery-r13-native/{release,asan}/accepted.txt`。Worker 丢失重派产生两个独立的 3,591 字节对象，回收窗口内有 2 次 fenced INSERT、2 次 journal INSERT、0 次生产 journal SELECT 及 12 次独立观测。

真实 MinIO 故障注入覆盖丢失拒绝回复和延迟落盘，验证保留未知预留、清扫已确认对象；Kafka 回放与 PostgreSQL 接管验证 V157 记录的区间，V143 旧标记保持保留。两个独立 JVM 均发现 Paimon、Lance 和 Iceberg 三个工厂，并从打包的 Paimon 插件访问同一测试命名空间。运行合同见 [Shuffle 写入预留](../configuration/shuffle-service.md)、[CDC 回执](../architecture/streaming.md)、[暂存对象清理](../architecture/distributed-writes.md) 和 [插件版本要求](../architecture/connectors.md)。

## 运行合同与关闭门槛 {#hard-gates}

1. 正常状态等待、重连和诊断投影零 journal SELECT。显式历史、未知提交和接管限在对应权威边界。正常持久 journal 新事件以单条 INSERT 完成，无独立读回。目录、授权、统计和分片枚举按实际 SQL 与连接器调用分别计数，逐项消除同一权威版本的重复读取。
2. Shuffle 建流、续租、关闭及恢复可访问权威库。数据面 batch/chunk 零同步授权 SQL，生产按有界窗口预留和发布。对象身份、序号、覆盖、摘要、owner epoch 和已接纳 attempt 必须可证明。
3. 从入口到结果区分 ACK、Ready、首末批、EOF、逻辑终态和物理排空。每项发布和实际清理都需要精确身份与证据。旧 owner 不得确认新代次状态，未知目录提交不能推定成功或提前删除。
4. 同一版本交付 Coordinator、Worker、Native、Shuffle Service、CLI、JDBC 和 benchmark。候选使用独立测试 schema 和对象前缀。每条生产路径保留唯一权威入口，删除退役调用、配置和注册后用实际入口复测。协议、JNI、descriptor golden 和模块规则按仓库要求验证。把复测命令、commit、运行环境、原始日志和结果摘要写入此文件或链接到可复核产物。按实际覆盖关闭并移出对应待办。纯更名批次记录声明、运行注册和合同等价证据。

## 交付与回退 {#delivery}

同一组提交通过 [PR #127](https://github.com/pangrova-io/pangrova/pull/127) 交付。PR 记录变更、复现命令、测试结果及同机基线差异，并单独跟踪托管 CI 的状态。主线前进时复测受影响的范围。回退时按依赖逆序撤回完整批次，以同一版本重建相关角色并复验。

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
