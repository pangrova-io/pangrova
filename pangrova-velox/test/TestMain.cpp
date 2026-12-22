#include <gtest/gtest.h>
#include <folly/init/Init.h>
#include <google/protobuf/stubs/common.h>

#include "TestMemoryHelper.h"
#include "engine/velox/runtime/NativeEngineLifecycle.h"

namespace {

// SDK globals and folly must be ready before the first Velox runtime.
// GoogleTest discovery must never start a Worker during static initialization.
class RuntimeEnvironment final : public ::testing::Environment {
 public:
  void SetUp() override {
    pangrova::test::detail::ensureRuntimeInitialized();
  }

  void TearDown() override {
    pangrova::jni::shutdownVeloxRuntime();
    pangrova::jni::NativeEngineLifecycle::instance().finalizeProcess();
  }
};

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  folly::Init init{&argc, &argv, false};
  ::testing::AddGlobalTestEnvironment(new RuntimeEnvironment());
  const int result = RUN_ALL_TESTS();
  google::protobuf::ShutdownProtobufLibrary();
  return result;
}
