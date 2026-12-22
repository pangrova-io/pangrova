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

// The ordered artifact projection serializes the original provider ACK
// independently of S3's legacy field, and reopens the exact frozen scope.
TEST(ExactObjectRouteTest, PreservesOrderedOssOriginalReceiptAndLiveRoute) {
  ObjectStoreExecutionBinding storage;
  *storage.mutable_catalog() = fixture::qualifiedOss().catalog();
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* settings = storage.mutable_oss();
  settings->set_endpoint("https://127.0.0.1:9000");
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  ArtifactStorageAuthority authority;
  *authority.mutable_catalog() = storage.catalog();
  authority.set_root_uri("oss://bucket/warehouse/generation-001");
  authority.set_exact_revision_scope_sha256(fixture::unhex(
      "7c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03"));
  authority.set_exact_revision_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  const ArtifactObjectRevision original(ArtifactObjectProvider::OSS,
      authority.root_uri() + "/artifact.bin", "original", 17, std::string(32, 'a'));
  ArtifactObject written;
  written.set_opaque_uri(original.uri());
  written.set_size_bytes(original.size());
  written.mutable_checksum()->set_algorithm(Checksum::ALGORITHM_SHA256);
  written.mutable_checksum()->set_digest(original.sha256());
  ASSERT_EQ(qualifiedArtifactProvider(authority), ExactObjectRevisionRef::PROVIDER_OSS);
  ASSERT_NO_THROW(projectArtifactOriginalRevision(authority, original, true, written));
  EXPECT_TRUE(written.s3_version_id().empty());
  ASSERT_TRUE(written.has_exact_revision());
  EXPECT_EQ(written.exact_revision().provider(), ExactObjectRevisionRef::PROVIDER_OSS);
  EXPECT_EQ(written.exact_revision().version_id(), original.version());
  ArtifactObject reopened;
  ASSERT_TRUE(reopened.ParseFromString(written.SerializeAsString()));
  EXPECT_NO_THROW(requireQualifiedArtifactRevision(authority, reopened));
  const auto route = requireQualifiedOssArtifactRoute(authority, reopened.opaque_uri(), storage, "tenant");
  EXPECT_EQ(route.bucket, "bucket");
  EXPECT_EQ(route.region, "cn-hangzhou");
  EXPECT_TRUE(route.pathStyle());
  EXPECT_TRUE(route.tls);
}

// Same managed-source-v2 ObjectLocation scope as Java and the existing
// official Rust storage fixture. This tests typed root arithmetic only;
// it does not admit public managed OSS reads.
TEST(ExactObjectRouteTest, PreservesTheSharedManagedRootScopeForBothProviders) {
  for (const auto provider : {ExactObjectRevisionRef::PROVIDER_S3, ExactObjectRevisionRef::PROVIDER_OSS}) {
    const bool s3 = provider == ExactObjectRevisionRef::PROVIDER_S3;
    const std::string root = s3 ? "s3://bucket/warehouse/table.lance" : "oss://bucket/warehouse/table.lance";
    const std::string endpoint = s3 ? "https://localhost:9000" : "https://127.0.0.1:9000";
    const std::string region = s3 ? "us-east-1" : "cn-hangzhou";
    const std::string scope = fixture::unhex(s3 ?
        "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c" :
        "b7376ad67b698514cce7c415369eb0ffe55207cbf33f7e992757cdcf066d043d");
    ObjectStoreExecutionBinding storage;
    *storage.mutable_catalog() = fixture::qualifiedOss().catalog();
    storage.mutable_catalog()->set_connector_provider("lance");
    storage.set_tenant_id("tenant");
    storage.set_warehouse_uri(s3 ? "s3://bucket/warehouse" : "oss://bucket/warehouse");
    if (s3) {
      auto* settings = storage.mutable_s3();
      settings->set_endpoint(endpoint); settings->set_region(region);
      settings->set_path_style_access(true); settings->set_tls_enabled(true);
    } else {
      auto* settings = storage.mutable_oss();
      settings->set_endpoint(endpoint); settings->set_region(region);
      settings->set_path_style_access(true); settings->set_tls_enabled(true);
    }
    const auto catalog = storage.catalog().SerializeAsString();
    const auto uri = root + "/data/member.lance";
    const auto route = requireExactObjectRoute({provider, uri, "warehouse/table.lance/data/member.lance",
        scope, catalog, root, ExactObjectRouteProfile::ManagedSource}, storage, "tenant");
    ExactObjectRevisionRef original;
    original.set_provider(provider);
    original.set_scope_sha256(scope);
    original.set_object_key("warehouse/table.lance/data/member.lance");
    original.set_version_id("original");
    original.set_size_bytes(17);
    const auto retained = requireRetainedExactObjectRoute(original, uri, storage.catalog(), root,
        ExactObjectRouteProfile::ManagedSource, storage, "tenant");
    EXPECT_EQ(retained.bucket, route.bucket);
    EXPECT_EQ(retained.endpoint, route.endpoint);
    EXPECT_EQ(retained.region, route.region);
    EXPECT_EQ(retained.addressing, route.addressing);
    EXPECT_EQ(retained.tls, route.tls);
    EXPECT_EQ(route.bucket, "bucket");
    EXPECT_EQ(route.endpoint, endpoint);
    EXPECT_EQ(route.region, region);
    EXPECT_TRUE(route.pathStyle());
    EXPECT_TRUE(route.tls);
    if (s3) {
      // The private original writer derives exactly the same established
      // Java managed-source scope for its admitted DATA allocation.
      pangrova::protocol::v2::LanceWriteBinding original;
      original.set_dataset_uri(root);
      *original.mutable_catalog() = storage.catalog();
      original.mutable_ordinary_file()->mutable_task_attempt();
      original.mutable_ordinary_file()->set_data_uri(uri);
      EXPECT_EQ(ordinaryFileProviderFromRoot(root), provider);
      EXPECT_EQ(originalOrdinaryFileScope(original, storage, "tenant"), scope);
      const auto ordinary = requireOrdinaryFileRoute({provider, uri, "warehouse/table.lance/data/member.lance",
          scope, catalog, root, ExactObjectRouteProfile::ManagedSource}, storage, "tenant");
      EXPECT_EQ(ordinary.endpoint, route.endpoint);
      EXPECT_EQ(ordinary.region, route.region);
      const auto manifest = root + "/_pangrova/prepared/" + std::string(64, 'a') + ".manifest";
      const auto key = manifest.substr(std::string("s3://bucket/").size());
      const ExactObjectRouteIdentity source{provider, manifest, key, scope, catalog, root,
          ExactObjectRouteProfile::ManagedSource};
      EXPECT_EQ(requireOrdinaryFileRoute(source, storage, "tenant").endpoint, endpoint);
      EXPECT_THROW(requireOrdinaryFileRoute(source, storage, "another"), std::invalid_argument);
      auto changed = storage;
      changed.mutable_catalog()->set_catalog_revision(storage.catalog().catalog_revision() + 1);
      EXPECT_THROW(requireOrdinaryFileRoute(source, changed, "tenant"), std::invalid_argument);
      changed = storage;
      changed.GetReflection()->MutableUnknownFields(&changed)->AddVarint(5000, 1);
      EXPECT_THROW(requireOrdinaryFileRoute(source, changed, "tenant"), std::invalid_argument);
      changed = storage;
      changed.mutable_oss();
      EXPECT_THROW(requireOrdinaryFileRoute(source, changed, "tenant"), std::invalid_argument);
    }
  }
}

// Independent canonical eleven-field framing with the artifact-generation-v2
// profile. This is identity arithmetic, not a provider or publication grant.
TEST(ExactObjectRouteTest, PreservesOriginalOrdinaryOssWriteEncryptionScope) {
  namespace pb = pangrova::protocol::v2;
  pb::ObjectStoreExecutionBinding storage;
  storage.mutable_catalog()->set_catalog_name("lake");
  storage.mutable_catalog()->set_connector_provider("lance");
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* oss = storage.mutable_oss();
  oss->set_endpoint("https://oss.example.test");
  oss->set_region("cn-hangzhou");
  oss->set_path_style_access(true);
  oss->set_tls_enabled(true);
  const std::string catalog = storage.catalog().SerializeAsString();
  const std::string root = "oss://bucket/warehouse/table.lance";
  const std::string uri = root + "/data/member.lance";
  auto* policy = storage.mutable_ordinary_oss_write_policy();
  const auto check = [&](pb::OrdinaryOssWritePolicy::ServerSideEncryption algorithm,
      const std::string& kmsKey, const std::string& digest) {
    policy->set_server_side_encryption(algorithm);
    policy->set_kms_key_id(kmsKey);
    policy->set_scope_sha256(digest);
    const auto route = requireOrdinaryOssWriteRoute({pb::ExactObjectRevisionRef::PROVIDER_OSS,
        uri, "warehouse/table.lance/data/member.lance", digest, catalog, root,
        ExactObjectRouteProfile::ManagedSource}, storage, "tenant");
    EXPECT_EQ(route.bucket, "bucket");
    EXPECT_EQ(route.endpoint, "https://oss.example.test");
    EXPECT_EQ(route.region, "cn-hangzhou");
    EXPECT_TRUE(route.tls);
    EXPECT_TRUE(route.pathStyle());
  };
  check(pb::OrdinaryOssWritePolicy::AES256, "", fixture::unhex("ad9885718f1befa2b30d5da572122a67a47a5840dbacfbe33ccfe679ddc0196c"));
  check(pb::OrdinaryOssWritePolicy::KMS, "fixture-managed-key", fixture::unhex("e4e081d7322f23a2f87f607ecfb91b1ec19e9e13453336e5ae094f0c7d9d9e4e"));
}

TEST(ExactObjectRouteTest, SeparatesQualifiedOssDatasetMetadataAndTaskAdmissions) {
  ObjectStoreExecutionBinding storage;
  storage.mutable_catalog()->set_catalog_name("lake");
  storage.mutable_catalog()->set_connector_provider("lance");
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* oss = storage.mutable_oss();
  oss->set_endpoint("https://oss.example.test");
  oss->set_region("cn-hangzhou");
  oss->set_path_style_access(true);
  oss->set_tls_enabled(true);

  const std::string root = "oss://bucket/warehouse/table.lance";
  const std::string uri = root + "/data/member.lance";
  const auto scope = fixture::unhex("ad9885718f1befa2b30d5da572122a67a47a5840dbacfbe33ccfe679ddc0196c");
  ExactObjectRevisionRef original;
  original.set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  original.set_scope_sha256(scope);
  original.set_object_key("warehouse/table.lance/data/member.lance");
  original.set_version_id("original");
  original.set_size_bytes(17);
  auto* policy = storage.mutable_qualified_lance_oss_selected_read();
  policy->set_server_side_encryption(OrdinaryOssWritePolicy::AES256);
  policy->set_scope_sha256(scope);
  const std::string admitted(32, 'a');
  const auto read = [&](std::string_view digest, bool metadata) {
    return requireQualifiedOssSelectedReadRoute(original, uri, storage.catalog(), root,
        storage, "tenant", digest, metadata);
  };

  policy->set_metadata_request_sha256(admitted);
  EXPECT_EQ(read(admitted, true).bucket, "bucket");
  EXPECT_THROW(read(admitted, false), std::invalid_argument);
  EXPECT_THROW(read(std::string(32, 'b'), true), std::invalid_argument);
  policy->set_task_sha256(admitted);
  EXPECT_EQ(read(admitted, false).bucket, "bucket");
  EXPECT_THROW(read(admitted, true), std::invalid_argument);
  EXPECT_THROW(ordinaryFileProvider(storage), std::invalid_argument);
  storage.mutable_qualified_lance_oss_blob_read();
  EXPECT_THROW(read(admitted, false), std::invalid_argument);
}

TEST(ExactObjectRouteTest, BindsSingleOssBTreeToItsOwnEncryptedOriginalAndReadPhase) {
  ObjectStoreExecutionBinding storage;
  storage.mutable_catalog()->set_catalog_name("lake");
  storage.mutable_catalog()->set_connector_provider("lance");
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://bucket/warehouse");
  auto* oss = storage.mutable_oss();
  oss->set_endpoint("https://oss.example.test");
  oss->set_region("cn-hangzhou");
  oss->set_path_style_access(true);
  oss->set_tls_enabled(true);
  const auto scope = fixture::unhex("ad9885718f1befa2b30d5da572122a67a47a5840dbacfbe33ccfe679ddc0196c");
  AcceptedSourceSnapshotRef accepted;
  *accepted.mutable_catalog() = storage.catalog();
  accepted.set_tenant_id("tenant");
  accepted.set_dataset_uri("oss://bucket/warehouse/table.lance");
  accepted.set_manifest_relative_path("_versions/2.manifest");
  accepted.set_exact_revision_scope_sha256(scope);
  LanceReadObjectReceipt receipt;
  receipt.set_relative_path(accepted.manifest_relative_path());
  auto* original = receipt.mutable_revision();
  original->set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  original->set_scope_sha256(scope);
  original->set_object_key("warehouse/table.lance/" + receipt.relative_path());
  original->set_version_id("original");
  original->set_size_bytes(17);

  const std::string admitted(32, 'a');
  auto* policy = storage.mutable_qualified_lance_scalar_read();
  policy->set_exact_contributors(1);
  policy->set_server_side_encryption(OrdinaryOssWritePolicy::AES256);
  policy->set_scope_sha256(scope);
  policy->set_metadata_request_sha256(admitted);
  const auto read = [&](bool metadata) {
    return requireQualifiedOssScalarReadRoute(accepted, receipt, storage, "tenant", admitted, metadata);
  };
  EXPECT_EQ(read(true).bucket, "bucket");
  EXPECT_THROW(read(false), std::invalid_argument);
  receipt.set_relative_path("_indices/segment/page_data.lance");
  original->set_object_key("warehouse/table.lance/" + receipt.relative_path());
  EXPECT_THROW(read(true), std::invalid_argument);
  policy->set_task_sha256(admitted);
  policy->set_selection_sha256(std::string(32, 'b'));
  EXPECT_THROW(read(false), std::invalid_argument);
  policy->clear_metadata_request_sha256();
  EXPECT_EQ(read(false).bucket, "bucket");
  policy->set_exact_contributors(2);
  EXPECT_THROW(read(false), std::invalid_argument);
  policy->set_exact_contributors(1);
  policy->set_exact_residual(true);
  EXPECT_THROW(read(false), std::invalid_argument);
  policy->set_exact_residual(false);
  policy->clear_server_side_encryption();
  EXPECT_THROW(read(false), std::invalid_argument);
  policy->set_server_side_encryption(OrdinaryOssWritePolicy::AES256);
  original->set_version_id("null");
  EXPECT_THROW(read(false), std::invalid_argument);
  original->set_version_id("original");
  storage.mutable_qualified_lance_oss_selected_read();
  EXPECT_THROW(read(false), std::invalid_argument);
}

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
