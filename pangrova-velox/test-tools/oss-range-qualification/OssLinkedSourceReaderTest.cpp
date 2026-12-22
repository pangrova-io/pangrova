#include "OrdinaryOssReadFixture.h"
#include "engine/resource/ScopedSourceReaderFactory.h"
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
  auto reader = openScopedSourceReader(split, storage, "tenant");
  EXPECT_TRUE(AlibabaCloud::OSS::IsSdkInitialized());
  EXPECT_THROW(openScopedSourceReader(split, storage, "other"), std::invalid_argument);
  reader.reset();
  EXPECT_FALSE(AlibabaCloud::OSS::IsSdkInitialized());
}

TEST(OssLinkedSourceReaderTest, ReaderAndArtifactShareOneSdkLifetime) {
  namespace sdk = AlibabaCloud::OSS;
  const auto task = test::oss::fixture("https://127.0.0.1:443", true, "original", "old", 4);
  const auto& split = task.splits(0);
  const auto& storage = task.worker_local_storage_bindings(0);
  auto openReader = [&] { return openScopedSourceReader(split, storage, "tenant"); };
  auto openArtifact = [&] {
    return openScopedArtifactStorage(ArtifactObjectProvider::OSS, storage.SerializeAsString());
  };
  ASSERT_FALSE(sdk::IsSdkInitialized());
  {
    auto reader = openReader();
    auto artifact = openArtifact();
    reader.reset();
    EXPECT_TRUE(sdk::IsSdkInitialized());
    artifact.reset();
    EXPECT_FALSE(sdk::IsSdkInitialized());
  }
  {
    auto artifact = openArtifact();
    auto reader = openReader();
    artifact.reset();
    EXPECT_TRUE(sdk::IsSdkInitialized());
    reader.reset();
    EXPECT_FALSE(sdk::IsSdkInitialized());
  }
}

}  // namespace
}  // namespace pangrova::resource
