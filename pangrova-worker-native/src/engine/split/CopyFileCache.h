#pragma once

#include "engine/resource/FileContentIdentity.h"
#include "engine/split/SplitConfig.h"
#include "velox/common/config/Config.h"

#include <folly/String.h>

#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace pangrova::split {

// Worker-only COPY binding. The admission command covers the original principal,
// storage profile, backend and owner. No credentials or grant are stored in Velox IDs.
inline std::shared_ptr<const facebook::velox::config::ConfigBase> copyFileCacheScope(
    const std::string& tenant, const std::string& authority) {
  return std::make_shared<const facebook::velox::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {"pangrova.copy.tenant", tenant}, {"pangrova.copy.authority", authority}});
}

struct CopyFileCacheIds {
  std::string group;
  std::string file;
};

// Called only after TaskBudgetReadFile::verifySha256 on the opened local file.
// The private random materialization directory is not the original object path.
inline std::optional<CopyFileCacheIds> copyFileCacheIds(const SplitConfig& split, const std::string& tenant) {
  if (tenant.empty() || split.connector_id != "copy" || split.file_format != FileFormatType::PARQUET ||
      split.start_offset != 0 || split.length <= 0 || split.expected_file_sha256.size() != 32 ||
      split.exact_source || split.exact_paimon_mor || split.exact_iceberg_equality ||
      !split.file_system_config || split.table_name.empty() || split.data_object_id.empty() ||
      split.source_snapshot.empty() || split.file_path.empty() || split.file_path.front() != '/') {
    return std::nullopt;
  }
  const auto& scope = *split.file_system_config;
  const auto authority = scope.get<std::string>("pangrova.copy.authority");
  if (!authority || authority->size() != 32 || scope.get<std::string>("pangrova.copy.tenant") != tenant) {
    return std::nullopt;
  }
  const auto directory = std::filesystem::path(split.file_path).parent_path();
  const auto separator = split.data_object_id.rfind('/');
  const auto framed = [](std::string_view domain, std::initializer_list<std::string_view> fields) {
    resource::FileContentDigest digest;
    digest.append(domain);
    for (const auto field : fields) {
      digest.append(std::to_string(field.size()));
      digest.append(":");
      digest.append(field);
    }
    return std::string(domain) + folly::hexlify<std::string>(digest.finish().sha256);
  };
  auto group = framed("pangrova:copy-group:v1:", {tenant, *authority, directory.parent_path().string(),
      split.table_name, std::string_view(split.data_object_id).substr(0, separator)});
  auto file = framed("pangrova:copy-file:v1:", {group, split.data_object_id, split.source_snapshot,
      std::to_string(split.length), split.expected_file_sha256});
  return CopyFileCacheIds{std::move(group), std::move(file)};
}

}  // namespace pangrova::split
