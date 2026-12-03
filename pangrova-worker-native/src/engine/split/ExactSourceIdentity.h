#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split {

// Original split and authenticated Worker-local context retained together for DWIO.
struct ExactSourceReadContext {
  protocol::v2::DataSplit split;
  std::shared_ptr<const protocol::v2::ObjectStoreExecutionBinding> storage;
  uint64_t deadline_epoch_ms;
};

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
  std::string table_root;
  bool paimon{false};
};

// Private Native qualification: only the exact whole Iceberg Parquet shape
// supported by the existing original-source contract; provider activation is
// a separately qualified storage concern.
ExactSourceIdentity requireExactSourceIdentity(const protocol::v2::DataSplit& split);

// Pure identity/shape inspection of the retained Paimon whole append file.
// Returns only its canonical split identifier, never a provider read grant.
// Submission additionally requires the original publication root.
std::string inspectPaimonExactSourceIdentity(const protocol::v2::DataSplit& split);

// Non-secret literal route derived from the original receipt. This is not a
// permission or the provider's transport endpoint validation.
enum class ObjectAddressingMode { VirtualHosted, PathStyle, Cname };

struct ExactSourceStorageRoute {
  std::string bucket;
  std::string endpoint;
  std::string region;
  ObjectAddressingMode addressing;
  bool tls;
  bool pathStyle() const { return addressing == ObjectAddressingMode::PathStyle; }
  bool cname() const { return addressing == ObjectAddressingMode::Cname; }
};
ExactSourceStorageRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

}  // namespace pangrova::split
