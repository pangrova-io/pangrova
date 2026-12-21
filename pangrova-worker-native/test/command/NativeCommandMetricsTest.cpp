// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "engine/resource/WorkerCacheDirectory.h"

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <utility>
#include <vector>

#include "TestMemoryHelper.h"
#include "TestTempDirectory.h"
#include "command/NativeCommandDispatcher.h"
#include "jni/RuntimeInitializer.h"
#include "pangrova/protocol/v2/runtime.pb.h"
#include "velox/common/caching/AsyncDataCache.h"
#include "velox/common/caching/FileIds.h"
#include "velox/common/caching/SsdCache.h"

DECLARE_bool(velox_ssd_odirect);

namespace pangrova::jni::test {
namespace {

namespace proto = pangrova::protocol::v2;
namespace cache = facebook::velox::cache;

class NativeCommandMetricsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    shutdownVeloxRuntime();
    // This fixture tests byte accounting with real file writes, not direct I/O
    // support on the test volume. Velox SSD tests use buffered I/O for the same reason.
    FLAGS_velox_ssd_odirect = false;
    NativeRuntimeConfig config;
    config.max_memory_bytes = 1024L * 1024 * 1024;
    config.io_thread_count = 2;
    config.cache_enabled = true;
    config.ram_cache_bytes = 64L * 1024 * 1024;
    config.ssd_cache_path = (directory_.path() / "ssd").string();
    config.ssd_cache_bytes = 64L * 1024 * 1024;
    config.ssd_shards = 1;
    config.checkpoint_interval_bytes = 0;
    config.artifact_cache_path = (directory_.path() / "artifact").string();
    std::filesystem::create_directories(config.artifact_cache_path);
    config.artifact_cache_bytes = 64L * 1024 * 1024;
    config.artifact_index_memory_bytes = 16L * 1024 * 1024;
    initializeVeloxRuntime(config);
    ASSERT_TRUE(std::filesystem::is_regular_file(directory_.path() / "ssd" / "pages-0"));
    ASSERT_FALSE(std::filesystem::exists(directory_.path() / "ssd0"));
    EXPECT_THROW((void)pangrova::resource::WorkerCacheDirectory(directory_.path() / "ssd"),
                 std::runtime_error);
  }

  void TearDown() override {
    shutdownVeloxRuntime();
    FLAGS_velox_ssd_odirect = previousSsdOdirect_;
    pangrova::test::detail::ensureRuntimeInitialized();
  }

  proto::RuntimeCommandResponse execute(proto::RuntimeCommand command) {
    command.mutable_protocol()->set_major(2);
    command.mutable_protocol()->set_minor(0);
    command.mutable_protocol()->set_rollout_epoch("test");
    const auto request = command.SerializeAsString();
    const auto responseBytes = dispatchCommand(
        std::vector<uint8_t>(request.begin(), request.end()));
    proto::RuntimeCommandResponse response;
    EXPECT_TRUE(response.ParseFromArray(responseBytes.data(), responseBytes.size()));
    EXPECT_TRUE(response.success()) << response.error().message();
    return response;
  }

  void expectResidentSsdBytes(uint64_t bytes) {
    proto::RuntimeCommand command;
    command.set_command_type(proto::RUNTIME_COMMAND_TYPE_GET_METRICS);
    const auto response = execute(std::move(command));
    proto::NativeMetricsSnapshot metrics;
    ASSERT_TRUE(response.payload().UnpackTo(&metrics));
    ASSERT_TRUE(metrics.has_cache());
    EXPECT_EQ(metrics.cache().ssd_used_bytes(), bytes);
  }

  const bool previousSsdOdirect_ = FLAGS_velox_ssd_odirect;
  pangrova::test::TestTempDirectory directory_;
};

TEST_F(NativeCommandMetricsTest, SsdUsageReportsResidentBytesNotWrittenBytes) {
  auto* dataCache = globalAsyncDataCache();
  ASSERT_NE(dataCache, nullptr);
  auto* ssd = dataCache->ssdCache();
  ASSERT_NE(ssd, nullptr);
  expectResidentSsdBytes(0);

  constexpr uint64_t payloadBytes = 4096;
  facebook::velox::StringIdLease file(
      facebook::velox::fileIds(), (directory_.path() / "ordinary-input").string());
  auto pin = dataCache->findOrCreate({file.id(), 0}, payloadBytes);
  ASSERT_FALSE(pin.empty());
  ASSERT_TRUE(pin.checkedEntry()->isExclusive());
  for (auto range : pin.checkedEntry()->dataRanges(payloadBytes)) {
    std::fill(range.begin(), range.end(), 'a');
  }
  pin.checkedEntry()->setExclusiveToShared(false);
  std::vector<cache::CachePin> pins;
  pins.push_back(std::move(pin));
  ASSERT_TRUE(ssd->startWrite());
  ssd->write(std::move(pins));
  ssd->waitForWriteToFinish();
  EXPECT_EQ(static_cast<uint64_t>(ssd->stats().bytesWritten), payloadBytes);
  EXPECT_EQ(static_cast<uint64_t>(ssd->stats().bytesCached), payloadBytes);
  expectResidentSsdBytes(payloadBytes);

  // Only this fixture's owned cache is retired; no source storage is changed.
  dataCache->clear();
  ssd->clear();
  EXPECT_EQ(static_cast<uint64_t>(ssd->stats().bytesWritten), payloadBytes);
  EXPECT_EQ(static_cast<uint64_t>(ssd->stats().bytesCached), 0);
  expectResidentSsdBytes(0);
}

TEST_F(NativeCommandMetricsTest, MemoryPressureShrinksRamNotSsdCapacity) {
  auto* dataCache = globalAsyncDataCache();
  ASSERT_NE(dataCache, nullptr);
  auto* ssd = dataCache->ssdCache();
  ASSERT_NE(ssd, nullptr);
  constexpr uint64_t blockBytes = 1024 * 1024;
  constexpr uint64_t blocks = 40;
  constexpr uint64_t totalBytes = blockBytes * blocks;
  ASSERT_EQ(ssd->maxBytes(), 64 * blockBytes);
  ASSERT_GE(dataCache->allocator()->capacity() / 4, totalBytes);
  facebook::velox::StringIdLease file(
      facebook::velox::fileIds(), (directory_.path() / "ram-input").string());
  for (uint64_t block = 0; block < blocks; ++block) {
    auto pin = dataCache->findOrCreate({file.id(), block * blockBytes}, blockBytes);
    ASSERT_FALSE(pin.empty());
    ASSERT_TRUE(pin.checkedEntry()->isExclusive());
    for (auto range : pin.checkedEntry()->dataRanges(blockBytes)) {
      std::fill(range.begin(), range.end(), 'b');
    }
    pin.checkedEntry()->setExclusiveToShared(false);
  }
  EXPECT_EQ(dataCache->refreshStats().largeSize, totalBytes);

  proto::MemoryPressureRequest pressure;
  pressure.set_level(proto::MEMORY_PRESSURE_LEVEL_MEDIUM);
  proto::RuntimeCommand command;
  command.set_command_type(proto::RUNTIME_COMMAND_TYPE_MEMORY_PRESSURE);
  command.mutable_payload()->PackFrom(pressure);
  ASSERT_TRUE(execute(command).success());
  EXPECT_EQ(dataCache->refreshStats().largeSize, totalBytes);

  pressure.set_level(proto::MEMORY_PRESSURE_LEVEL_HIGH);
  command.mutable_payload()->PackFrom(pressure);
  ASSERT_TRUE(execute(command).success());
  // The SSD's 16 MiB quarter-capacity is not a RAM pressure target.
  // The actual RAM allocator can reclaim all 40 MiB of unpinned entries.
  EXPECT_EQ(dataCache->refreshStats().largeSize, 0);
  expectResidentSsdBytes(0);
}

}  // namespace
}  // namespace pangrova::jni::test
