#include "ExactSourceIdentityFixture.h"
#include "engine/resource/ExactObjectRoute.h"

#include <gtest/gtest.h>

namespace pangrova::resource::test {
namespace {
using namespace protocol::v2;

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
    return requireExactObjectRoute({ExactObjectRevisionRef::PROVIDER_OSS,
        "oss://bucket/warehouse/generation-001/artifact.bin",
        "warehouse/generation-001/artifact.bin", scope, catalog,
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
