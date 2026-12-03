#include "ExactSourceIdentityFixture.h"
#include "engine/resource/ExactObjectRoute.h"

#include <gtest/gtest.h>

#include <array>
#include <string_view>

namespace pangrova::resource::test {
namespace {
using namespace protocol::v2;

// These literals are produced by the actual Java ObjectRevisionCodec and
// tested against the same canonical text vectors in ObjectRevisionCodecTest.
TEST(ExactObjectRouteTest, ReadsTheCanonicalJavaArtifactRevisionWire) {
  struct WireCase {
    ExactObjectRevisionRef::Provider provider;
    std::string_view scope;
    std::string_view wire;
  };
  const std::array<WireCase, 2> cases{{
      {ExactObjectRevisionRef::PROVIDER_S3,
       "b034da842a56d333281d7937bdbb7a0928b52484d03ba16c4b0017d1dc114cae",
       "08011220b034da842a56d333281d7937bdbb7a0928b52484d03ba16c4b0017d1dc114cae"
       "1a2577617265686f7573652f67656e65726174696f6e2d3030312f61727469666163742e"
       "62696e22086f726967696e616c2811"},
      {ExactObjectRevisionRef::PROVIDER_OSS,
       "7c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03",
       "080212207c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03"
       "1a2577617265686f7573652f67656e65726174696f6e2d3030312f61727469666163742e"
       "62696e22086f726967696e616c2811"},
  }};
  for (const auto& item : cases) {
    ExactObjectRevisionRef receipt;
    ASSERT_TRUE(receipt.ParseFromString(fixture::unhex(item.wire)));
    EXPECT_TRUE(validExactObjectRevisionEnvelope(receipt));
    EXPECT_EQ(receipt.provider(), item.provider);
    EXPECT_EQ(receipt.scope_sha256(), fixture::unhex(item.scope));
    EXPECT_EQ(receipt.object_key(), "warehouse/generation-001/artifact.bin");
    EXPECT_EQ(receipt.version_id(), "original");
    EXPECT_EQ(receipt.size_bytes(), 17);
  }
}

TEST(ExactObjectRouteTest, RetainsOriginalTypedArtifactAndLegacyProjectionForTheSameScope) {
  ArtifactStorageAuthority authority;
  authority.set_require_s3_version(true);
  authority.set_root_uri("s3://bucket/warehouse/generation-001");
  authority.set_exact_revision_scope_sha256(fixture::unhex(
      "b034da842a56d333281d7937bdbb7a0928b52484d03ba16c4b0017d1dc114cae"));
  ArtifactObject original;
  original.set_opaque_uri("s3://bucket/warehouse/generation-001/artifact.bin");
  original.set_s3_version_id("original");
  original.set_size_bytes(17);
  EXPECT_NO_THROW(requireTypedArtifactRevision(authority, original));
  auto* receipt = original.mutable_exact_revision();
  receipt->set_provider(ExactObjectRevisionRef::PROVIDER_S3);
  receipt->set_scope_sha256(authority.exact_revision_scope_sha256());
  receipt->set_object_key("warehouse/generation-001/artifact.bin");
  receipt->set_version_id("original");
  receipt->set_size_bytes(17);
  ArtifactObject restored;
  ASSERT_TRUE(restored.ParseFromString(original.SerializeAsString()));
  ASSERT_TRUE(restored.has_exact_revision());
  EXPECT_EQ(restored.exact_revision().SerializeAsString(), receipt->SerializeAsString());
  EXPECT_NO_THROW(requireTypedArtifactRevision(authority, restored));
}

// Independent canonical eleven-field framing with the artifact-generation-v2
// profile. This is identity arithmetic, not a provider or publication grant.
TEST(ExactObjectRouteTest, PreservesArtifactRootIdentityAcrossQualifiedAddressingModes) {
  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = fixture::qualifiedOss().catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* settings = storage.mutable_oss();
  settings->set_endpoint("https://127.0.0.1:9000");
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  const auto catalog = storage.catalog().SerializeAsString();
  auto scope = fixture::unhex("7c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03");
  auto routeFor = [&] {
    ExactObjectRevisionRef retained;
    retained.set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
    retained.set_scope_sha256(scope);
    retained.set_object_key("warehouse/generation-001/artifact.bin");
    retained.set_version_id("original");
    retained.set_size_bytes(17);
    ExactObjectRevisionRef original;
    EXPECT_TRUE(original.ParseFromString(retained.SerializeAsString()));
    EXPECT_TRUE(validExactObjectRevisionEnvelope(original));
    return requireExactObjectRoute({original.provider(),
        "oss://bucket/warehouse/generation-001/artifact.bin",
        original.object_key(), original.scope_sha256(), catalog,
        "oss://bucket/warehouse/generation-001", ExactObjectRouteProfile::ArtifactGeneration},
        storage, "tenant");
  };
  auto route = routeFor();
  EXPECT_EQ(route.bucket, "bucket");
  EXPECT_EQ(route.endpoint, "https://127.0.0.1:9000");
  EXPECT_EQ(route.region, "cn-hangzhou");
  EXPECT_TRUE(route.pathStyle());
  EXPECT_TRUE(route.tls);

  settings->set_endpoint("https://files.example.com");
  settings->set_path_style_access(false);
  settings->set_addressing_mode(OssExecutionSettings::ADDRESSING_MODE_CNAME);
  scope = fixture::unhex("ddef286771c02fbf935abc8affee0b99b0f51d808e8729a7c96c4b4a7b35bc72");
  route = routeFor();
  EXPECT_EQ(route.bucket, "bucket");
  EXPECT_EQ(route.endpoint, "https://files.example.com");
  EXPECT_TRUE(route.cname());
  EXPECT_TRUE(route.tls);
}

}  // namespace
}  // namespace pangrova::resource::test
