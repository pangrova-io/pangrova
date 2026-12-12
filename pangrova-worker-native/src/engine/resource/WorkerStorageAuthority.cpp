#include "engine/resource/WorkerStorageAuthority.h"

#include "engine/resource/ExactObjectRoute.h"

#include <filesystem>
#include <stdexcept>
#include <utility>

namespace pangrova::resource {
namespace {

std::pair<std::string, std::filesystem::path> storageLocation(const std::string& uri) {
  if (uri.empty() || uri.size() > 8192 || uri.find_first_of("\\?#") != std::string::npos) {
    throw std::invalid_argument("Invalid absolute storage location");
  }
  std::string kind = "file";
  std::string raw = uri;
  if (uri.starts_with("file:")) {
    raw = uri.substr(5);
    if (raw.starts_with("//")) {
      if (!raw.starts_with("///")) throw std::invalid_argument("Remote file authority is forbidden");
      raw.erase(0, 2);
    }
  } else if (uri.starts_with("s3://")) {
    const auto slash = uri.find('/', 5);
    if (uri.size() == 5 || slash == 5) throw std::invalid_argument("S3 bucket is missing");
    kind = slash == std::string::npos ? uri : uri.substr(0, slash);
    raw = slash == std::string::npos ? "/" : uri.substr(slash);
  } else if (uri.starts_with("oss://")) {
    const auto slash = uri.find('/', 6);
    if (uri.size() == 6 || slash == 6) throw std::invalid_argument("OSS bucket is missing");
    kind = slash == std::string::npos ? uri : uri.substr(0, slash);
    raw = slash == std::string::npos ? "/" : uri.substr(slash);
  }
  std::string decoded;
  for (size_t index = 0; index < raw.size(); ++index) {
    if (raw[index] != '%') { decoded += raw[index]; continue; }
    if (index + 2 >= raw.size()) throw std::invalid_argument("Malformed percent encoding");
    const auto digit = [](char value) -> int {
      if (value >= '0' && value <= '9') return value - '0';
      if (value >= 'a' && value <= 'f') return value - 'a' + 10;
      if (value >= 'A' && value <= 'F') return value - 'A' + 10;
      return -1;
    };
    const int high = digit(raw[index + 1]), low = digit(raw[index + 2]);
    if (high < 0 || low < 0) throw std::invalid_argument("Malformed percent encoding");
    const char value = static_cast<char>((high << 4) | low);
    if (value == '/' || value == '\\' || value == 0 || value == '%') {
      throw std::invalid_argument("Encoded storage separator is forbidden");
    }
    decoded += value;
    index += 2;
  }
  std::filesystem::path path(decoded);
  if (!path.is_absolute()) throw std::invalid_argument("Storage path must be absolute");
  for (const auto& segment : path) {
    if (segment == "." || segment == "..") throw std::invalid_argument("Storage traversal is forbidden");
  }
  return {kind, path.lexically_normal()};
}

void requireSupportedNativeProvider(const protocol::v2::ObjectStoreExecutionBinding& binding) {
  // A credential for one provider must never be silently ignored or routed to another.
  const auto& warehouse = binding.warehouse_uri();
  if (binding.has_s3() && !warehouse.starts_with("s3://")) {
    throw std::invalid_argument("S3 storage settings require an S3 warehouse");
  }
  if (!binding.has_oss() && !warehouse.starts_with("oss://")) return;
#ifdef PANGROVA_LINK_OSS_READER
  const auto& oss = binding.oss();
  if (!binding.has_oss() || binding.has_s3() || !oss.tls_enabled() ||
      !boundedExactObjectField(oss.region(), 4096) || !boundedExactObjectField(oss.endpoint(), 4096) ||
      !oss.endpoint().starts_with("https://")) {
    throw std::invalid_argument("OSS storage requires exclusive provider settings and a TLS origin");
  }
  requireExactObjectLocation(protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS, warehouse, true);
#else
  throw std::invalid_argument("Native OSS storage is not supported");
#endif
}

}  // namespace

void validateStorageLocation(const protocol::v2::ObjectStoreExecutionBinding& binding,
                             const std::string& uri) {
  requireSupportedNativeProvider(binding);
  validateStorageLocation(binding.warehouse_uri(), uri);
}

void validateStorageLocation(const std::string& warehouse, const std::string& uri) {
  const auto [root_kind, root] = storageLocation(warehouse);
  const auto [kind, path] = storageLocation(uri);
  auto root_part = root.begin(), path_part = path.begin();
  for (; root_part != root.end() && path_part != path.end(); ++root_part, ++path_part) {
    if (*root_part != *path_part) break;
  }
  if (kind != root_kind || root_part != root.end() || path_part == path.end()) {
    throw std::invalid_argument("Storage location escapes its exact catalog warehouse");
  }
}

const protocol::v2::ObjectStoreExecutionBinding& selectWorkerLocalStorageAuthority(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant) {
  const protocol::v2::ObjectStoreExecutionBinding* selected = nullptr;
  for (const auto& binding : bindings) {
    if (binding.catalog().SerializeAsString() != catalog.SerializeAsString() ||
        binding.tenant_id() != tenant) continue;
    if (selected) throw std::invalid_argument("Duplicate Worker-local storage authority");
    selected = &binding;
  }
  if (!selected) throw std::invalid_argument("Dataset access requires exact Worker-local catalog storage");
  return *selected;
}

const protocol::v2::ObjectStoreExecutionBinding& requireWorkerLocalStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog,
    const std::string& tenant, const std::string& uri) {
  const auto& selected = selectWorkerLocalStorageAuthority(bindings, catalog, tenant);
  requireSupportedNativeProvider(selected);
  if (!uri.empty()) validateStorageLocation(selected.warehouse_uri(), uri);
  return selected;
}

std::string resolveArtifactStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::ArtifactStorageAuthority& authority,
    const std::string& tenant, const std::string& uri, bool allow_root) {
  const auto& root = authority.root_uri();
  const auto& catalog = authority.catalog();
  if (!authority.has_catalog() || root.empty() ||
      !authority.GetReflection()->GetUnknownFields(authority).empty() ||
      catalog.catalog_name().empty() || catalog.connector_provider().empty() ||
      catalog.catalog_incarnation_id().empty() || catalog.catalog_revision() == 0 ||
      catalog.configuration_fingerprint().algorithm() != protocol::v2::Checksum::ALGORITHM_SHA256 ||
      catalog.configuration_fingerprint().digest().size() != 32) {
    throw std::invalid_argument("Invalid artifact storage authority");
  }
  const auto provider = qualifiedArtifactProvider(authority);
  const auto& storage = requireWorkerLocalStorage(bindings, authority.catalog(), tenant, root);
  if (!allow_root || uri != root) validateStorageLocation(root, uri);
  validateStorageLocation(storage, uri);
  // The ordered writer checks its real attempt child before any provider
  // write if staging is exactly the root. Reads always have an object child.
  if (provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS && uri != root) {
    requireQualifiedOssArtifactRoute(authority, uri, storage, tenant);
  }
  return storage.SerializeAsString();
}

std::string workerLocalStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog,
    const std::string& tenant, const std::string& uri) {
  return requireWorkerLocalStorage(bindings, catalog, tenant, uri).SerializeAsString();
}

}  // namespace pangrova::resource
