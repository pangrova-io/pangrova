// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

// Unit tests for NativeEngineLifecycle: idempotent init/shutdown, re-init
// lifecycle, accessor validity, and stale handle rejection after re-init.

#include "TestMemoryHelper.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"
#include "engine/velox/memory/VeloxMemoryGovernor.h"
#include "velox/connectors/ConnectorRegistry.h"
#if __has_include("velox/connectors/hive/storage_adapters/s3fs/RegisterS3FileSystem.h")
#include "velox/connectors/hive/storage_adapters/s3fs/S3FileSystem.h"
#endif
#include "velox/exec/ExchangeSource.h"
#include "velox/exec/Operator.h"
#include "velox/expression/FunctionRegistrySnapshot.h"
#include "engine/velox/connector/PangrovaVeloxConnector.h"

#include <arrow/c/abi.h>
#include <stdexcept>

#include "velox/vector/FlatVector.h"
#include "velox/vector/arrow/Bridge.h"

#include <gtest/gtest.h>

#include "jni/RuntimeInitializer.h"
#include "command/resource/HandleRegistry.h"
#include "engine/executor/driver/TaskExecutor.h"

namespace pangrova::jni {
namespace {

constexpr int64_t kTestMemoryBytes = 256L * 1024 * 1024;

NativeRuntimeConfig makeTestConfig() {
  NativeRuntimeConfig config;
  config.max_memory_bytes = kTestMemoryBytes;
  config.io_thread_count = 2;
  config.cache_enabled = false;
  config.num_drivers = 1;
  return config;
}

pangrova::executor::TaskExecutorConfig makeTaskConfig(const std::string& id) {
  pangrova::executor::TaskExecutorConfig config;
  config.function_registry =
      facebook::velox::exec::FunctionRegistrySnapshot::capture();
  config.task_id = id;
  config.query_id = "test-query";
  return config;
}

class NativeEngineLifecycleTest : public ::testing::Test {
 protected:
  void SetUp() override {
    test::detail::ensureRuntimeInitialized();
  }

  void TearDown() override {
    // Ensure the runtime is initialized for subsequent test suites.
    auto& mgr = NativeEngineLifecycle::instance();
    if (!mgr.isInitialized()) {
      initializeVeloxRuntime(makeTestConfig());
    }
  }
};

// Read only while the process-wide registry is quiescent.
struct RegistryObservation : facebook::velox::exec::Operator {
  static auto counts() {
    return std::make_pair(translators().size(), facebook::velox::exec::ExchangeSource::factories().size());
  }
};

TEST_F(NativeEngineLifecycleTest, ProcessRegistriesStayBoundedAcrossRestarts) {
  initializeVeloxRuntime(makeTestConfig());
  const auto baseline = RegistryObservation::counts();
  ASSERT_GE(baseline.first, 8);
  ASSERT_GT(baseline.second, 0);
  for (int cycle = 0; cycle < 100; ++cycle) {
    SCOPED_TRACE(cycle);
    if (cycle % 2 == 0) {
      shutdownVeloxRuntime();
      shutdownVeloxRuntime();
    }
    initializeVeloxRuntime(makeTestConfig());
    ASSERT_EQ(RegistryObservation::counts(), baseline);
#if __has_include("velox/connectors/hive/storage_adapters/s3fs/RegisterS3FileSystem.h")
    // Velox returns true only to the caller that initializes the SDK.
    ASSERT_FALSE(facebook::velox::filesystems::initializeS3());
#endif
    ASSERT_TRUE(NativeEngineLifecycle::instance().isInitialized());
  }
}

TEST_F(NativeEngineLifecycleTest, FailedInitializationPreservesForeignConnectorAndProcessRegistries) {
  using Connector = pangrova::velox::PangrovaVeloxConnector;
  auto& registry = facebook::velox::connector::ConnectorRegistry::global();
  const auto baseline = RegistryObservation::counts();
  shutdownVeloxRuntime();
  auto foreign = std::make_shared<Connector>(Connector::kConnectorId, nullptr);
  ASSERT_TRUE(registry.insert(Connector::kConnectorId, foreign));
  EXPECT_THROW(initializeVeloxRuntime(makeTestConfig()), std::logic_error);
  EXPECT_FALSE(NativeEngineLifecycle::instance().isInitialized());
  EXPECT_EQ(registry.find(Connector::kConnectorId), foreign);
  EXPECT_TRUE(registry.erase(Connector::kConnectorId));
  initializeVeloxRuntime(makeTestConfig());
  EXPECT_EQ(RegistryObservation::counts(), baseline);
  EXPECT_NE(registry.find(Connector::kConnectorId), foreign);
}

TEST_F(NativeEngineLifecycleTest, ShutdownDoesNotEraseAnExternallyReplacedConnector) {
  using Connector = pangrova::velox::PangrovaVeloxConnector;
  auto& registry = facebook::velox::connector::ConnectorRegistry::global();
  auto original = registry.find(Connector::kConnectorId);
  ASSERT_NE(original, nullptr);
  auto replacement = std::make_shared<Connector>(Connector::kConnectorId, nullptr);
  ASSERT_FALSE(registry.insert(Connector::kConnectorId, replacement, true));
  EXPECT_THROW(shutdownVeloxRuntime(), std::logic_error);
  EXPECT_FALSE(NativeEngineLifecycle::instance().isInitialized());
  EXPECT_EQ(registry.find(Connector::kConnectorId), replacement);
  EXPECT_THROW(initializeVeloxRuntime(makeTestConfig()), std::logic_error);
  EXPECT_THROW(NativeEngineLifecycle::instance().finalizeProcess(), std::logic_error);
  ASSERT_FALSE(registry.insert(Connector::kConnectorId, original, true));
  EXPECT_NO_THROW(shutdownVeloxRuntime());
  EXPECT_EQ(registry.find(Connector::kConnectorId), nullptr);
  initializeVeloxRuntime(makeTestConfig());
}

TEST_F(NativeEngineLifecycleTest, HeldTaskLeafFencesShutdownAndSurvivesUntilRelease) {
  initializeVeloxRuntime(makeTestConfig());
  auto& runtime = NativeEngineLifecycle::instance();
  auto* governor = runtime.veloxMemoryGovernor();
  auto* manager = governor->veloxMemoryManager();
  auto root = governor->createTaskPool("retained", "task", kTestMemoryBytes);
  auto leaf = root->addLeafChild("external");
  root.reset();
  auto* bytes = static_cast<char*>(leaf->allocate(128));
  bytes[0] = 'x';
  EXPECT_THROW(shutdownVeloxRuntime(), std::logic_error);
  EXPECT_FALSE(runtime.isInitialized());
  EXPECT_EQ(runtime.veloxMemoryGovernor(), nullptr);
  EXPECT_EQ(facebook::velox::memory::MemoryManager::getInstance(), manager);
  EXPECT_THROW(governor->createTaskPool("blocked", "task", kTestMemoryBytes), std::logic_error);
  EXPECT_THROW(initializeVeloxRuntime(makeTestConfig()), std::logic_error);
  EXPECT_EQ(bytes[0], 'x');
  leaf->free(bytes, 128);
  EXPECT_THROW(shutdownVeloxRuntime(), std::logic_error);
  leaf.reset();
  EXPECT_NO_THROW(shutdownVeloxRuntime());
  auto config = makeTestConfig();
  config.max_memory_bytes *= 2;
  initializeVeloxRuntime(config);
  EXPECT_EQ(runtime.veloxMemoryGovernor()->veloxMemoryManager()->capacity(), config.max_memory_bytes);
}

TEST_F(NativeEngineLifecycleTest, UntrackedLiteralLeafAlsoPreventsReplacementWithZeroAllocatedBytes) {
  initializeVeloxRuntime(makeTestConfig());
  auto* manager = facebook::velox::memory::MemoryManager::getInstance();
  auto literal = manager->addLeafPool("literal-owner");
  EXPECT_EQ(manager->getTotalBytes(), 0);
  EXPECT_THROW(initializeVeloxRuntime(makeTestConfig()), std::logic_error);
  EXPECT_EQ(facebook::velox::memory::MemoryManager::getInstance(), manager);
  literal.reset();
  EXPECT_NO_THROW(shutdownVeloxRuntime());
  initializeVeloxRuntime(makeTestConfig());
}

TEST_F(NativeEngineLifecycleTest, ReentrantShutdownFencesCallsWithoutInvalidatingBorrowers) {
  auto& runtime = NativeEngineLifecycle::instance();
  auto* governor = runtime.veloxMemoryGovernor();
  ASSERT_NE(governor, nullptr);
  {
    NativeEngineLifecycle::RuntimeCall call;
    EXPECT_THROW(runtime.beginDrain(), std::logic_error);
    EXPECT_THROW(shutdownVeloxRuntime(), std::logic_error);
    EXPECT_EQ(runtime.veloxMemoryGovernor(), nullptr);
    EXPECT_THROW(NativeEngineLifecycle::RuntimeCall{}, std::logic_error);
    EXPECT_GT(governor->totalMemory(), 0);
  }
  EXPECT_NO_THROW(shutdownVeloxRuntime());
  initializeVeloxRuntime(makeTestConfig());
}

TEST_F(NativeEngineLifecycleTest, ExportedArrowArrayFencesDrainUntilItsLastRelease) {
  namespace vx = facebook::velox;
  initializeVeloxRuntime(makeTestConfig());
  auto* governor = NativeEngineLifecycle::instance().veloxMemoryGovernor();
  auto root = governor->createTaskPool("arrow", "export", kTestMemoryBytes);
  auto leaf = root->addLeafChild("retained-vector");
  std::weak_ptr<vx::memory::MemoryPool> owner = leaf;
  auto values = vx::BaseVector::create<vx::FlatVector<int64_t>>(vx::BIGINT(), 2, leaf.get());
  values->set(0, 17);
  values->set(1, 43);
  ArrowArray array{};
  vx::exportToArrow(values, array, leaf.get());
  values.reset();
  leaf.reset();
  root.reset();
  EXPECT_THROW(shutdownVeloxRuntime(), std::logic_error);
  EXPECT_FALSE(owner.expired());
  EXPECT_EQ(static_cast<const int64_t*>(array.buffers[1])[1], 43);
  array.release(&array);
  EXPECT_EQ(array.release, nullptr);
  EXPECT_TRUE(owner.expired());
  EXPECT_NO_THROW(shutdownVeloxRuntime());
  initializeVeloxRuntime(makeTestConfig());
}

TEST_F(NativeEngineLifecycleTest, InitShutdownReinitLifecycle) {
  auto& mgr = NativeEngineLifecycle::instance();

  shutdownVeloxRuntime();
  EXPECT_FALSE(mgr.isInitialized());
  initializeVeloxRuntime(makeTestConfig());
  ASSERT_TRUE(mgr.isInitialized());
  EXPECT_NE(mgr.veloxMemoryGovernor(), nullptr);
  EXPECT_NE(mgr.executor(), nullptr);
  EXPECT_NE(mgr.ioExecutor(), nullptr);
}

TEST_F(NativeEngineLifecycleTest, RepeatedInitializationCreatesAReadyIncarnation) {
  auto& mgr = NativeEngineLifecycle::instance();
  initializeVeloxRuntime(makeTestConfig());
  initializeVeloxRuntime(makeTestConfig());
  EXPECT_TRUE(mgr.isInitialized());
  EXPECT_NE(mgr.veloxMemoryGovernor(), nullptr);
  EXPECT_NE(mgr.executor(), nullptr);
}

TEST_F(NativeEngineLifecycleTest, DoubleShutdownIsIdempotent) {
  auto& mgr = NativeEngineLifecycle::instance();
  shutdownVeloxRuntime();
  shutdownVeloxRuntime();
  EXPECT_FALSE(mgr.isInitialized());
  EXPECT_EQ(mgr.veloxMemoryGovernor(), nullptr);
}

TEST_F(NativeEngineLifecycleTest, StaleHandlesRejectedAfterReinit) {
  auto& mgr = NativeEngineLifecycle::instance();
  ASSERT_TRUE(mgr.isInitialized());

  // Verify HandleRegistry works with the current runtime.
  auto exec1 = std::make_shared<executor::TaskExecutor>(makeTaskConfig("t1"));
  int64_t handle1 = HandleRegistry::instance().create(std::move(exec1));
  ASSERT_GT(handle1, 0);

  auto acquired = HandleRegistry::instance().acquire(handle1);
  ASSERT_NE(acquired, nullptr);
  EXPECT_EQ(acquired->taskId(), "t1");

  acquired.reset();
  initializeVeloxRuntime(makeTestConfig());
  EXPECT_TRUE(mgr.isInitialized());
  EXPECT_THROW(HandleRegistry::instance().acquire(handle1), std::runtime_error);
  const auto next = HandleRegistry::instance().create(
      std::make_shared<executor::TaskExecutor>(makeTaskConfig("after-reinit")));
  EXPECT_GT(next, handle1);
  HandleRegistry::instance().release(next);
}

}  // namespace
}  // namespace pangrova::jni
