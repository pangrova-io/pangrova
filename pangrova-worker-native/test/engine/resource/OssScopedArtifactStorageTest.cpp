#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/ArtifactObjectRevision.h"
#include "engine/resource/WorkerStorageAuthority.h"

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>

namespace pangrova::resource {
namespace {

TEST(OssScopedArtifactStorageTest, OssProviderIsAdmittedInRevisionIdentity) {
  const std::string digest(32, 'x');
  const ArtifactObjectRevision revision(ArtifactObjectProvider::OSS,
      "oss://my-bucket/warehouse/table/data.parquet", "CAEQARiA", 2048, digest);
  EXPECT_EQ(revision.provider(), ArtifactObjectProvider::OSS);
  EXPECT_EQ(revision.uri(), "oss://my-bucket/warehouse/table/data.parquet");
  EXPECT_EQ(revision.version(), "CAEQARiA");
  EXPECT_EQ(revision.size(), 2048);
  EXPECT_EQ(revision.sha256(), digest);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsInvalidScheme) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "s3://wrong-scheme/warehouse/data.parquet", "v1", 1024, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsEmptyVersion) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://bucket/key", "", 1024, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsNullVersion) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://bucket/key", "null", 1024, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsZeroSize) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://bucket/key", "v1", 0, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsBadDigestLength) {
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://bucket/key", "v1", 1024, "short"),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, FactoryRejectsOssWithoutLink) {
  // Without PANGROVA_LINK_OSS_READER, the factory must reject OSS.
  // With PANGROVA_LINK_OSS_READER, the factory would accept a valid binding.
  // This test verifies the unconditional rejection path when the binding is
  // completely invalid (not a valid protobuf).
#ifndef PANGROVA_LINK_OSS_READER
  EXPECT_THROW(
      openScopedArtifactStorage(ArtifactObjectProvider::OSS, "not-a-binding"),
      std::invalid_argument);
#else
  // When linked, an invalid binding still fails, but with a parse error.
  EXPECT_THROW(
      openScopedArtifactStorage(ArtifactObjectProvider::OSS, "not-a-binding"),
      std::invalid_argument);
#endif
}

TEST(OssScopedArtifactStorageTest, FactoryRejectsUnknownProvider) {
  // Use an invalid provider enum value to test the unknown provider path.
  const auto invalid = static_cast<ArtifactObjectProvider>(99);
  EXPECT_THROW(
      openScopedArtifactStorage(invalid, "any-binding"),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, S3AndOssProvidersAreDistinct) {
  EXPECT_NE(ArtifactObjectProvider::S3, ArtifactObjectProvider::OSS);
}

TEST(OssScopedArtifactStorageTest, OssRevisionPreservesLargeVersionId) {
  const std::string digest(32, 'a');
  // OSS version IDs can be up to 1024 characters.
  const std::string longVersion(512, 'V');
  const ArtifactObjectRevision revision(ArtifactObjectProvider::OSS,
      "oss://bucket/path/to/file", longVersion, 4096, digest);
  EXPECT_EQ(revision.version(), longVersion);
  EXPECT_EQ(revision.version().size(), 512);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsBucketlessUri) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://", "v1", 1024, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, OssRevisionRejectsSchemeOnlyUri) {
  const std::string digest(32, 'x');
  EXPECT_THROW(
      ArtifactObjectRevision(ArtifactObjectProvider::OSS,
          "oss://bucket", "v1", 1024, digest),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, ValidateStorageLocationAcceptsOssChildOfWarehouse) {
  // OSS child URI under the same warehouse should be accepted.
  EXPECT_NO_THROW(
      validateStorageLocation("oss://my-bucket/warehouse",
          "oss://my-bucket/warehouse/table/data.parquet"));
}

TEST(OssScopedArtifactStorageTest, ValidateStorageLocationRejectsOssEscapingWarehouse) {
  // OSS URI that escapes the warehouse prefix should be rejected.
  EXPECT_THROW(
      validateStorageLocation("oss://my-bucket/warehouse",
          "oss://my-bucket/other/table/data.parquet"),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, ValidateStorageLocationRejectsOssBucketMismatch) {
  // OSS URI with a different bucket should be rejected.
  EXPECT_THROW(
      validateStorageLocation("oss://my-bucket/warehouse",
          "oss://other-bucket/warehouse/data.parquet"),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, ValidateStorageLocationRejectsOssMissingBucket) {
  EXPECT_THROW(
      validateStorageLocation("oss://my-bucket/warehouse",
          "oss:///warehouse/data.parquet"),
      std::invalid_argument);
}

TEST(OssScopedArtifactStorageTest, ValidateStorageLocationRejectsCrossProviderEscape) {
  // S3 URI cannot be a child of an OSS warehouse.
  EXPECT_THROW(
      validateStorageLocation("oss://my-bucket/warehouse",
          "s3://my-bucket/warehouse/data.parquet"),
      std::invalid_argument);
}

}  // namespace
}  // namespace pangrova::resource
