#pragma once

// Shared private exact-object qualification inputs. This produces the
// same canonical local qualification request for C++ and the Rust callback
// test, not a Lance-managed source receipt or a Worker admission route.
#include "pangrova/protocol/v2/task.pb.h"

#include <openssl/evp.h>
#include <array>
#include <chrono>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <string_view>

namespace pangrova::resource::test::oss {
namespace protocolV2 = protocol::v2;
using namespace std::chrono_literals;

inline std::string hex(std::string_view value) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : value) {
    result += digits[byte >> 4];
    result += digits[byte & 15];
  }
  return result;
}
inline std::string framedSha(std::initializer_list<std::string> values) {
  // Independent test producer of the canonical Java receipt framing. Tests
  // additionally compare fixed Native values to actual Java-generated goldens.
  std::string framed;
  for (const auto& value : values) {
    for (int shift : {24, 16, 8, 0}) framed += static_cast<char>((value.size() >> shift) & 255);
    framed += value;
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(framed.data(), framed.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1 || size != 32) {
    throw std::runtime_error("Fixture digest unavailable");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}

inline protocolV2::TaskRequest fixture(std::string endpoint, bool pathStyle, std::string name, std::string version,
    uint64_t size, std::string token = "fixture-sts",
    protocolV2::OssExecutionSettings::AddressingMode mode = protocolV2::OssExecutionSettings::ADDRESSING_MODE_UNSPECIFIED) {
  protocolV2::TaskRequest task;
  // All fixture splits that share one TaskObjectReadBudget are one task.
  static const auto admittedDeadline = std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + 2min).time_since_epoch()).count();
  task.set_deadline_epoch_ms(admittedDeadline);
  task.mutable_security()->set_tenant_id("tenant");
  auto& split = *task.add_splits();
  auto& storage = *task.add_worker_local_storage_bindings();
  auto* catalog = split.mutable_catalog();
  catalog->set_catalog_name("lake");
  catalog->set_connector_provider("iceberg");
  catalog->set_catalog_incarnation_id("immutable-id");
  catalog->set_catalog_revision(7);
  catalog->mutable_configuration_fingerprint()->set_algorithm(protocolV2::Checksum::ALGORITHM_SHA256);
  catalog->mutable_configuration_fingerprint()->set_digest(std::string(32, 'f'));
  const std::string key = "warehouse/" + name + ".parquet";
  const std::string uri = "oss://fixture-bucket/" + key;
  split.set_connector_id("iceberg");
  split.set_source_id("lake.db.records");
  split.set_source_snapshot("1");
  split.set_data_object_id(uri);
  split.set_opaque_location(uri);
  split.set_length(size);
  auto* detail = split.mutable_file_detail();
  detail->set_file_format(protocolV2::FILE_FORMAT_PARQUET);
  detail->mutable_iceberg()->set_read_mode(protocolV2::ICEBERG_READ_MODE_SNAPSHOT);
  detail->mutable_iceberg()->set_snapshot_id(1);
  detail->mutable_iceberg()->set_data_file_size_bytes(size);
  auto* receipt = split.mutable_exact_source_revision();
  const bool cname = mode == protocolV2::OssExecutionSettings::ADDRESSING_MODE_CNAME;
  const auto scope = framedSha({cname ? "pangrova-object-route-v2" : "pangrova-object-route-v1",
      "ordinary-source-file-v1", "OSS", "fixture-bucket", "warehouse", endpoint, "cn-hangzhou",
      "warehouse", cname ? "cname" : (pathStyle ? "true" : "false"), "", ""});
  receipt->set_provider(protocolV2::ExactObjectRevisionRef::PROVIDER_OSS);
  receipt->set_scope_sha256(scope);
  receipt->set_object_key(key);
  receipt->set_version_id(version);
  receipt->set_size_bytes(size);
  split.set_split_id("exact-source-v1:" + hex(framedSha({"pangrova-data-split-exact-v1", "iceberg",
      "lake.db.records", "1", uri, uri, "0", std::to_string(size), catalog->SerializeAsString(),
      "OSS", hex(scope), key, version, std::to_string(size)})));
  *storage.mutable_catalog() = *catalog;
  storage.set_tenant_id("tenant");
  storage.set_warehouse_uri("oss://fixture-bucket/warehouse");
  auto* settings = storage.mutable_oss();
  settings->set_endpoint(endpoint);
  settings->set_region("cn-hangzhou");
  settings->set_path_style_access(pathStyle);
  if (mode != protocolV2::OssExecutionSettings::ADDRESSING_MODE_UNSPECIFIED) settings->set_addressing_mode(mode);
  settings->set_tls_enabled(true);
  settings->set_access_key("fixture-access");
  settings->set_secret_key("fixture-secret");
  settings->set_security_token(token);
  return task;
}

// Private positive format-scan inputs with independently framed original
// publication identity and a whole Parquet file. No task submission route.
inline protocolV2::TaskRequest retainedFormatInput(const std::string& endpoint,
    bool paimon, uint64_t size, uint64_t rows) {
  const std::string format = paimon ? "paimon" : "iceberg";
  const std::string prefix = "warehouse/" + format;
  const std::string root = "oss://fixture-bucket/" + prefix;
  auto task = fixture(endpoint, true, format + "/data", "old", size);
  // Unlike the shared range fixture, every format scan owns a fresh task.
  task.set_deadline_epoch_ms(std::chrono::duration_cast<std::chrono::milliseconds>(
      (std::chrono::system_clock::now() + 2min).time_since_epoch()).count());
  auto& split = *task.mutable_splits(0);
  auto& storage = *task.mutable_worker_local_storage_bindings(0);
  split.set_connector_id(format);
  split.mutable_catalog()->set_connector_provider(format);
  *storage.mutable_catalog() = split.catalog();
  const std::string profile = paimon ? "paimon-retained-source-v1" : "iceberg-warehouse";
  auto* receipt = split.mutable_exact_source_revision();
  const auto scope = framedSha({"pangrova-object-route-v1", profile, "OSS", "fixture-bucket", prefix,
      endpoint, "cn-hangzhou", prefix, "true", "", ""});
  receipt->set_scope_sha256(scope);
  std::string suffix;
  if (paimon) {
    split.set_paimon_exact_table_root(root);
    auto* detail = split.mutable_file_detail();
    detail->Clear();
    detail->set_file_format(protocolV2::FILE_FORMAT_PARQUET);
    auto* scan = detail->mutable_physical_file_scan();
    scan->set_physical_rows(rows);
    scan->set_row_start(0);
    scan->set_row_end(rows);
    scan->set_file_schema_id(1);
    scan->mutable_schema_evolution();
    auto* table = detail->mutable_paimon();
    table->set_read_mode(protocolV2::PAIMON_READ_MODE_APPEND);
    table->set_snapshot_id(1);
    table->set_merge_engine(protocolV2::PAIMON_MERGE_ENGINE_DEDUPLICATE);
    table->set_changelog_producer(protocolV2::PAIMON_CHANGELOG_PRODUCER_NONE);
    table->mutable_merge_policy();
    auto* level = table->add_lsm_levels();
    level->set_level(0);
    level->set_total_record_count(static_cast<int64_t>(rows));
    auto* file = level->add_files();
    file->set_opaque_location(split.opaque_location());
    file->set_file_format(protocolV2::FILE_FORMAT_PARQUET);
    *file->mutable_scan() = *scan;
    file->set_file_size(size);
    file->set_min_sequence_number(1);
    file->set_max_sequence_number(1);
    suffix = hex(framedSha({"pangrova-data-split-exact-v1", format, split.source_id(),
        split.source_snapshot(), split.data_object_id(), split.opaque_location(), "0",
        std::to_string(size), split.catalog().SerializeAsString(), "OSS", hex(scope),
        receipt->object_key(), receipt->version_id(), std::to_string(size),
        profile, root, "paimon-append-whole-file-v1", detail->SerializeAsString(), "0"}));
  } else {
    split.set_iceberg_exact_table_root(root);
    suffix = hex(framedSha({"pangrova-data-split-exact-v1", format, split.source_id(),
        split.source_snapshot(), split.data_object_id(), split.opaque_location(), "0",
        std::to_string(size), split.catalog().SerializeAsString(), "OSS", hex(scope),
        receipt->object_key(), receipt->version_id(), std::to_string(size),
        profile, root, split.file_detail().iceberg().SerializeAsString(),
        split.file_detail().schema_evolution().SerializeAsString(), "0"}));
  }
  split.set_split_id("exact-source-v1:" + suffix);
  return task;
}

}  // namespace pangrova::resource::test::oss
