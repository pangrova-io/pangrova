#pragma once
#include "pangrova/protocol/v2/task.pb.h"
#include <string>
#include <string_view>

namespace pangrova::resource::test::fixture {
using namespace protocol::v2;
inline constexpr uint64_t kSize = 100ULL * 1024 * 1024 * 1024;
inline constexpr auto kUri = "s3://bucket/warehouse/file.parquet";
inline constexpr auto kOriginal = "exact-source-v1:99b2c37fbc3dcc3ce4375930c1e2c8c4cab4bf0bc83e7fa21f24b23d5300c1f1";
inline constexpr auto kNew = "exact-source-v1:47673c606a8feeb17628adfa28598283af0d3a069f5e8ef0da29925f0ba68954";

inline std::string unhex(std::string_view input) {
  std::string bytes;
  for (size_t offset = 0; offset < input.size(); offset += 2) {
    bytes.push_back(static_cast<char>(std::stoul(std::string(input.substr(offset, 2)), nullptr, 16)));
  }
  return bytes;
}

// These exact identities and raw scope were generated through the actual
// Java ExactSourceReadContract.attach and ObjectLocation.forRoot SPI.
inline DataSplit qualified(bool newer = false) {
  DataSplit split;
  split.set_split_id(newer ? kNew : kOriginal);
  split.set_connector_id("iceberg");
  split.set_source_id("lake.db.records");
  split.set_source_snapshot("1");
  split.set_data_object_id(kUri);
  split.set_opaque_location(kUri);
  split.set_length(kSize);
  auto* catalog = split.mutable_catalog();
  catalog->set_catalog_name("lake");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_incarnation_id("instance");
  catalog->set_catalog_revision(1);
  catalog->mutable_configuration_fingerprint()->set_algorithm(Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(
      unhex("66687aadf862bd776c8fc18b8e9f8e20089714856ee233b3902a591d0d5f2925"));
  auto* detail = split.mutable_file_detail();
  detail->set_file_format(FILE_FORMAT_PARQUET);
  detail->mutable_iceberg()->set_read_mode(ICEBERG_READ_MODE_SNAPSHOT);
  detail->mutable_iceberg()->set_snapshot_id(1);
  detail->mutable_iceberg()->set_data_file_size_bytes(kSize);
  auto* revision = split.mutable_exact_source_revision();
  revision->set_provider(ExactObjectRevisionRef::PROVIDER_S3);
  revision->set_scope_sha256(unhex("73249d7e56c99e55bfa2416b8f68f9e5759f1f42774708bf138b6c23eba50766"));
  revision->set_object_key("warehouse/file.parquet");
  revision->set_version_id(newer ? "new" : "old+version/=");
  revision->set_size_bytes(kSize);
  return split;
}

// Actual Java filesystem and source contract output for a separate OSS route.
inline constexpr auto kOssOriginal = "exact-source-v1:cf1490c758c27f0e6646650ee1fe24457e9d122138fa396fb3dbfce260b5ca65";
inline constexpr auto kOssNew = "exact-source-v1:cedb1c594a3f3fcd58baabc65371479b8c5777e26ca3d2ca0f4c83cc215df59c";
inline DataSplit qualifiedOss(bool newer = false) {
  auto split = qualified(newer);
  split.set_split_id(newer ? kOssNew : kOssOriginal);
  split.set_data_object_id("oss://bucket/warehouse/file.parquet");
  split.set_opaque_location("oss://bucket/warehouse/file.parquet");
  auto* revision = split.mutable_exact_source_revision();
  revision->set_provider(ExactObjectRevisionRef::PROVIDER_OSS);
  revision->set_scope_sha256(unhex("7c39e02a7d555bc9304801115f59d4cbf88fa4fe005a86ccf23740e4a8e6739f"));
  return split;
}

}  // namespace pangrova::resource::test::fixture
