#pragma once

#include <filesystem>
#include <string>

#include "pangrova/protocol/v2/runtime.pb.h"

namespace pangrova::test {

// Local component-fixture identity only. It is not a catalog deployment or an
// authority grant; production allocations and references come from Meta.
inline protocol::v2::CatalogExecutionBinding testDatasetCatalog() {
  protocol::v2::CatalogExecutionBinding catalog;
  catalog.set_catalog_name("test-lance");
  catalog.set_connector_provider("lance");
  catalog.set_catalog_incarnation_id("local-component-fixture");
  catalog.set_catalog_revision(1);
  catalog.mutable_configuration_fingerprint()->set_algorithm(
      protocol::v2::Checksum::ALGORITHM_SHA256);
  catalog.mutable_configuration_fingerprint()->set_digest(std::string(32, 't'));
  return catalog;
}

inline std::string testReadDetail(const protocol::v2::ScanPartitionDetail& partition) {
  protocol::v2::FileSplitDetail detail;
  detail.set_file_format(protocol::v2::FILE_FORMAT_LANCE);
  *detail.mutable_scan_partition() = partition;
  return detail.SerializeAsString();
}

inline std::string testStorageBinding(const std::string& dataset,
    const protocol::v2::CatalogExecutionBinding& catalog = testDatasetCatalog(),
    const std::string& tenant = "tenant-a") {
  protocol::v2::ObjectStoreExecutionBinding binding;
  *binding.mutable_catalog() = catalog;
  binding.set_tenant_id(tenant);
  binding.set_warehouse_uri(std::filesystem::path(dataset).parent_path().string());
  return binding.SerializeAsString();
}

}  // namespace pangrova::test
