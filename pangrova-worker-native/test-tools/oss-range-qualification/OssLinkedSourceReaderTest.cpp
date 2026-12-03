#include "OrdinaryOssReadFixture.h"
#include "engine/resource/ScopedArtifactStorage.h"

#include <alibabacloud/oss/OssClient.h>
#include <gtest/gtest.h>
#include <velox/connectors/hive/storage_adapters/s3fs/S3FileSystem.h>

namespace pangrova::resource {
namespace {

TEST(OssLinkedSourceReaderTest, UsesTheLinkedSignerUnderTheVeloxS3Runtime) {
  facebook::velox::filesystems::initializeS3();
  struct VeloxOwner {
    ~VeloxOwner() { facebook::velox::filesystems::finalizeS3(); }
  } veloxOwner;

  const auto task = test::oss::fixture("https://127.0.0.1:443", true, "original", "old", 4);
  const auto& split = task.splits(0);
  const auto& storage = task.worker_local_storage_bindings(0);
  auto reader = ScopedArtifactStorage::openSourceReader(split, storage, "tenant");
  EXPECT_TRUE(AlibabaCloud::OSS::IsSdkInitialized());
  EXPECT_THROW(ScopedArtifactStorage::openSourceReader(split, storage, "other"), std::invalid_argument);
  reader.reset();
  EXPECT_FALSE(AlibabaCloud::OSS::IsSdkInitialized());
}

}  // namespace
}  // namespace pangrova::resource
