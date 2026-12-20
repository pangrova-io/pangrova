#pragma once

#include <cstddef>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

constexpr size_t kMaximumOrdinaryDataFiles = 256;

inline size_t ordinaryMaximumFiles(const protocol::v2::OrdinaryDatasetFileIssuance& issue) {
  const auto count = issue.maximum_files() == 0 ? 1u : issue.maximum_files();
  if (count > kMaximumOrdinaryDataFiles) throw std::invalid_argument("Ordinary file bound exceeds its original cap");
  return count;
}

// A typed replacement still requires the caller to prove its original accepted base,
// versioned provider, and DATA/TRANSACTION custody.
inline bool ordinaryReplacement(const protocol::v2::LanceWriteBinding& binding,
    protocol::v2::ExactObjectRevisionRef::Provider provider) {
  namespace pb = protocol::v2;
  return binding.operation() == pb::LANCE_WRITE_OPERATION_OVERWRITE &&
      binding.schema_profile() == pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD &&
      (provider == pb::ExactObjectRevisionRef::PROVIDER_S3 || provider == pb::ExactObjectRevisionRef::PROVIDER_OSS);
}

inline bool ordinaryRowMutation(const protocol::v2::LanceWriteBinding& binding,
    protocol::v2::ExactObjectRevisionRef::Provider provider) {
  namespace pb = protocol::v2;
  return (binding.operation() == pb::LANCE_WRITE_OPERATION_UPDATE ||
          binding.operation() == pb::LANCE_WRITE_OPERATION_MERGE) &&
      binding.schema_profile() == pb::LANCE_DATASET_SCHEMA_PROFILE_STANDARD &&
      (provider == pb::ExactObjectRevisionRef::PROVIDER_S3 || provider == pb::ExactObjectRevisionRef::PROVIDER_OSS);
}

// Only the original attempt hash and the reserved ordinal define a file name.
inline std::string ordinaryFileName(std::string_view attemptName, size_t ordinal) {
  if (ordinal >= kMaximumOrdinaryDataFiles) throw std::invalid_argument("Unknown original ordinary file ordinal");
  auto name = std::string(attemptName);
  if (ordinal != 0) {
    auto suffix = std::to_string(ordinal);
    name += "-" + std::string(3 - suffix.size(), '0') + suffix;
  }
  return name + ".lance";
}

// This checks an already admitted per-task allocation; it grants no storage
// access and never allocates a new physical name or changes its receipt owner.
inline std::vector<std::string> requireOrdinaryFileUris(const protocol::v2::LanceWriteBinding& binding,
    std::string_view attemptName) {
  if (!binding.has_ordinary_file()) throw std::invalid_argument("No original ordinary file allocation");
  const auto& issue = binding.ordinary_file();
  const auto count = issue.data_uris_size() == 0 ? size_t{1} : static_cast<size_t>(issue.data_uris_size());
  if (count > ordinaryMaximumFiles(issue) || (issue.data_uris_size() == 1) ||
      (issue.data_uris_size() > 0 && issue.data_uris(0) != issue.data_uri())) {
    throw std::invalid_argument("Invalid original ordinary file roster");
  }
  std::vector<std::string> uris;
  uris.reserve(count);
  for (size_t ordinal = 0; ordinal < count; ++ordinal) {
    const auto& actual = issue.data_uris_size() == 0 ? issue.data_uri() : issue.data_uris(static_cast<int>(ordinal));
    if (actual != binding.dataset_uri() + "/data/" + ordinaryFileName(attemptName, ordinal)) {
      throw std::invalid_argument("Original ordinary file location differs from its allocated ordinal");
    }
    uris.push_back(actual);
  }
  return uris;
}

}  // namespace pangrova::resource
