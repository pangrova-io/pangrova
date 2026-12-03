#include "engine/resource/ArtifactObjectRevision.h"

#include <gtest/gtest.h>

namespace pangrova::resource {
namespace {

TEST(ArtifactObjectRevisionTest, PreservesTheOriginalProviderIdentity) {
  const std::string digest(32, 'd');
  const ArtifactObjectRevision s3(ArtifactObjectProvider::S3,
      "s3://bucket/warehouse/artifact.bin", "s3-original", 4096, digest);
  const ArtifactObjectRevision oss(ArtifactObjectProvider::OSS,
      "oss://bucket/warehouse/artifact.bin", "oss-original", 4096, digest);
  EXPECT_EQ(s3.provider(), ArtifactObjectProvider::S3);
  EXPECT_EQ(oss.provider(), ArtifactObjectProvider::OSS);
  EXPECT_EQ(s3.uri(), "s3://bucket/warehouse/artifact.bin");
  EXPECT_EQ(oss.uri(), "oss://bucket/warehouse/artifact.bin");
  EXPECT_EQ(s3.version(), "s3-original");
  EXPECT_EQ(oss.version(), "oss-original");
  EXPECT_EQ(s3.size(), 4096);
  EXPECT_EQ(oss.size(), 4096);
  EXPECT_EQ(s3.sha256(), digest);
  EXPECT_EQ(oss.sha256(), digest);
}

}  // namespace
}  // namespace pangrova::resource
