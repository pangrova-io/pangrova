#pragma once

#include <cstdint>
#include <string>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {

// The exact file identity is admitted independently of its table snapshot.
// The scoped storage lease separately verifies the original tenant, catalog
// and provider route against these canonical receipt fields.
struct ExactSourceIdentity {
  protocol::v2::ExactObjectRevisionRef::Provider provider;
  std::string uri;
  std::string object_key;
  std::string provider_version;
  std::string scope_sha256;
  std::string catalog;
  std::string read_name;
  uint64_t size;
};

// Private Native qualification: only the exact whole Iceberg Parquet shape
// supported by the existing original-source contract; provider activation is
// a separately qualified storage concern.
ExactSourceIdentity requireExactSourceIdentity(const protocol::v2::DataSplit& split);

// Non-secret literal route derived from the original receipt. This is not a
// permission or the provider's transport endpoint validation.
struct ExactSourceStorageRoute {
  std::string bucket;
  std::string endpoint;
  std::string region;
  bool path_style;
  bool tls;
};
ExactSourceStorageRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

}  // namespace pangrova::split
