#include "engine/resource/ExactObjectRoute.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

#include <openssl/crypto.h>
#include <openssl/evp.h>

namespace pangrova::resource {
namespace {
using namespace protocol::v2;

bool known(const google::protobuf::Message& message) {
  return message.GetReflection()->GetUnknownFields(message).empty();
}
bool nonblank(std::string_view value) {
  return std::any_of(value.begin(), value.end(), [](unsigned char c) { return c > 0x20; });
}
void frame(std::string& output, std::string_view value) {
  if (value.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("Exact object route field exceeds its wire frame");
  }
  const auto length = static_cast<uint32_t>(value.size());
  for (int shift : {24, 16, 8, 0}) output.push_back(static_cast<char>((length >> shift) & 0xff));
  output.append(value);
}
std::string digest(std::string_view input) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(input.data(), input.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1 || size != 32) {
    throw std::runtime_error("Cannot compute exact object route scope");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}
std::string_view profileName(ExactObjectRouteProfile profile) {
  switch (profile) {
    case ExactObjectRouteProfile::OrdinarySource: return "ordinary-source-file-v1";
    case ExactObjectRouteProfile::IcebergWarehouse: return "iceberg-warehouse";
    case ExactObjectRouteProfile::PaimonRetainedSource: return "paimon-retained-source-v1";
    case ExactObjectRouteProfile::ArtifactGeneration: return "artifact-generation-v2";
    case ExactObjectRouteProfile::ScalarIndex: return "scalar-index";
    case ExactObjectRouteProfile::ManagedSource: return "managed-source-v2";
    case ExactObjectRouteProfile::LanceExternalRead: return "lance-external-observation-v1";
    case ExactObjectRouteProfile::PaimonExternalRead:
    case ExactObjectRouteProfile::IcebergExternalRead: return "external-table-metadata-observation-v1";
  }
  throw std::invalid_argument("Unknown exact object route profile");
}
}  // namespace

bool boundedExactObjectField(std::string_view value, size_t maximum) {
  if (!nonblank(value) || value.size() > maximum
      || std::any_of(value.begin(), value.end(),
          [](unsigned char c) { return c < 0x20 || c == 0x7f; })) return false;
  // Java's canonical receipt also rejects ISO C1 controls in UTF-8.
  for (size_t i = 1; i < value.size(); ++i) {
    if (static_cast<unsigned char>(value[i - 1]) == 0xc2
        && static_cast<unsigned char>(value[i]) >= 0x80
        && static_cast<unsigned char>(value[i]) <= 0x9f) return false;
  }
  return true;
}
bool validExactObjectRevisionEnvelope(const ExactObjectRevisionRef& receipt) {
  return known(receipt)
      && (receipt.provider() == ExactObjectRevisionRef::PROVIDER_S3
          || receipt.provider() == ExactObjectRevisionRef::PROVIDER_OSS)
      && receipt.scope_sha256().size() == 32 && receipt.has_size_bytes()
      && boundedExactObjectField(receipt.version_id(), 1024) && receipt.version_id() != "null"
      && receipt.version_id().find(' ') == std::string::npos;
}

std::string_view exactObjectProviderName(ExactObjectRevisionRef::Provider provider) {
  if (provider == ExactObjectRevisionRef::PROVIDER_S3) return "S3";
  if (provider == ExactObjectRevisionRef::PROVIDER_OSS) return "OSS";
  throw std::invalid_argument("Invalid exact source provider");
}

namespace {
std::string_view providerScheme(ExactObjectRevisionRef::Provider provider) {
  return exactObjectProviderName(provider) == "S3" ? "s3://" : "oss://";
}
bool canonicalKey(std::string_view key) {
  if (!boundedExactObjectField(key, 1024) || key.find_first_of("%\\?# ") != std::string_view::npos) return false;
  for (size_t start = 0;;) {
    const auto end = key.find('/', start);
    const auto segment = key.substr(start, end == std::string_view::npos ? end : end - start);
    if (segment.empty() || segment == "." || segment == "..") return false;
    if (end == std::string_view::npos) return true;
    start = end + 1;
  }
}
}  // namespace

std::pair<std::string_view, std::string_view> requireExactObjectLocation(
    ExactObjectRevisionRef::Provider provider, std::string_view uri, bool root) {
  const auto scheme = providerScheme(provider);
  if (!uri.starts_with(scheme)) throw std::invalid_argument("Invalid exact source provider URI");
  const auto path = uri.substr(scheme.size());
  const auto separator = path.find('/');
  if (separator == 0 || (separator == std::string_view::npos && !root)) {
    throw std::invalid_argument("Missing exact source bucket or key");
  }
  const auto bucket = separator == std::string_view::npos ? path : path.substr(0, separator);
  auto key = separator == std::string_view::npos ? std::string_view{} : path.substr(separator + 1);
  if (root && key.size() > 1 && key.ends_with('/')) key.remove_suffix(1);
  if (bucket.empty() || !std::all_of(bucket.begin(), bucket.end(), [](unsigned char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-';
      }) || (!(root && key.empty()) && !canonicalKey(key))) {
    throw std::invalid_argument("Invalid canonical exact source bucket or key");
  }
  return {bucket, key};
}
void requireTypedArtifactRevision(const ArtifactStorageAuthority& authority, const ArtifactObject& object) {
  if (authority.exact_revision_provider() != ExactObjectRevisionRef::PROVIDER_UNSPECIFIED) {
    throw std::invalid_argument("Existing artifact projection requires the established S3 or local authority");
  }
  if (!object.has_exact_revision()) return;
  const auto& revision = object.exact_revision();
  if (!authority.require_s3_version() || authority.exact_revision_scope_sha256().size() != 32
      || !validExactObjectRevisionEnvelope(revision) || revision.provider() != ExactObjectRevisionRef::PROVIDER_S3
      || revision.scope_sha256() != authority.exact_revision_scope_sha256()
      || revision.version_id() != object.s3_version_id() || revision.size_bytes() != object.size_bytes()) {
    throw std::invalid_argument("Typed artifact differs from its frozen S3 storage authority");
  }
  const auto [bucket, key] = requireExactObjectLocation(revision.provider(), object.opaque_uri(), false);
  const auto [rootBucket, root] = requireExactObjectLocation(revision.provider(), authority.root_uri(), true);
  if (bucket != rootBucket || root.empty() || key != revision.object_key()
      || !key.starts_with(std::string(root) + "/")) {
    throw std::invalid_argument("Typed artifact differs from its original generation root and key");
  }
}

bool isQualifiedOssArtifact(const ArtifactStorageAuthority& authority) {
  return authority.exact_revision_provider() == ExactObjectRevisionRef::PROVIDER_OSS;
}

ExactObjectRevisionRef::Provider qualifiedArtifactProvider(const ArtifactStorageAuthority& authority) {
  const auto& root = authority.root_uri();
  const auto& scope = authority.exact_revision_scope_sha256();
  if (!known(authority) || root.empty() || root.size() > 8192) {
    throw std::invalid_argument("Invalid artifact storage root authority");
  }
  if (isQualifiedOssArtifact(authority)) {
    if (authority.require_s3_version() || scope.size() != 32 ||
        requireExactObjectLocation(ExactObjectRevisionRef::PROVIDER_OSS, root, true).second.empty()) {
      throw std::invalid_argument("Qualified OSS artifact requires an explicit generation root and scope");
    }
    return ExactObjectRevisionRef::PROVIDER_OSS;
  }
  if (authority.exact_revision_provider() != ExactObjectRevisionRef::PROVIDER_UNSPECIFIED ||
      authority.require_s3_version() != root.starts_with("s3://") ||
      (!scope.empty() && (!authority.require_s3_version() || scope.size() != 32)) ||
      !(root.starts_with("/") || root.starts_with("file:/") || root.starts_with("s3://"))) {
    throw std::invalid_argument("Invalid artifact storage provider authority");
  }
  return authority.require_s3_version() ? ExactObjectRevisionRef::PROVIDER_S3 :
      ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
}

void requireQualifiedArtifactRevision(const ArtifactStorageAuthority& authority, const ArtifactObject& object) {
  if (!isQualifiedOssArtifact(authority)) {
    requireTypedArtifactRevision(authority, object);
    return;
  }
  const auto provider = qualifiedArtifactProvider(authority);
  if (!object.has_exact_revision() || !object.s3_version_id().empty()) {
    throw std::invalid_argument("Qualified OSS artifact requires the original typed provider receipt");
  }
  const auto& revision = object.exact_revision();
  if (!validExactObjectRevisionEnvelope(revision) || revision.provider() != provider ||
      revision.scope_sha256() != authority.exact_revision_scope_sha256() ||
      revision.size_bytes() != object.size_bytes()) {
    throw std::invalid_argument("Typed OSS artifact differs from its frozen scope");
  }
  const auto [bucket, key] = requireExactObjectLocation(provider, object.opaque_uri(), false);
  const auto [rootBucket, root] = requireExactObjectLocation(provider, authority.root_uri(), true);
  if (bucket != rootBucket || key != revision.object_key() || !key.starts_with(std::string(root) + "/")) {
    throw std::invalid_argument("Typed OSS artifact differs from its original generation root and key");
  }
}

void projectArtifactOriginalRevision(const ArtifactStorageAuthority& authority,
    const ArtifactObjectRevision& original, bool ordered, ArtifactObject& object) {
  const auto oss = isQualifiedOssArtifact(authority);
  if (original.uri() != object.opaque_uri() || original.size() != object.size_bytes() ||
      original.sha256() != object.checksum().digest() ||
      (oss ? (!ordered || original.provider() != ArtifactObjectProvider::OSS) :
          original.provider() != ArtifactObjectProvider::S3)) {
    throw std::invalid_argument("Artifact report differs from its original provider observation");
  }
  object.clear_s3_version_id();
  object.clear_exact_revision();
  if (!oss) object.set_s3_version_id(original.version());
  if (oss || (ordered && !authority.exact_revision_scope_sha256().empty())) {
    const auto provider = qualifiedArtifactProvider(authority);
    auto* typed = object.mutable_exact_revision();
    typed->set_provider(provider);
    typed->set_scope_sha256(authority.exact_revision_scope_sha256());
    const auto location = requireExactObjectLocation(provider, original.uri(), false);
    typed->set_object_key(std::string(location.second));
    typed->set_version_id(original.version());
    typed->set_size_bytes(original.size());
    requireQualifiedArtifactRevision(authority, object);
  }
}

// Reject any second role, including a new field unknown to the current read profile.
static void requireExclusiveOssRead(const ObjectStoreExecutionBinding& storage, int role) {
  std::vector<const google::protobuf::FieldDescriptor*> fields;
  storage.GetReflection()->ListFields(storage, &fields);
  for (const auto* field : fields) {
    if (field->number() != role && field->number() != ObjectStoreExecutionBinding::kCatalogFieldNumber &&
        field->number() != ObjectStoreExecutionBinding::kTenantIdFieldNumber &&
        field->number() != ObjectStoreExecutionBinding::kWarehouseUriFieldNumber &&
        field->number() != ObjectStoreExecutionBinding::kOssFieldNumber) {
      throw std::invalid_argument("Original OSS read cannot share another storage role");
    }
  }
}

static void requireManagedOssParquetRoute(const ExactObjectRouteIdentity& source,
    const ObjectStoreExecutionBinding& storage, std::string_view encryption) {
  const auto& marker = storage.qualified_managed_oss_parquet_read();
  const bool scalar = source.profile == ExactObjectRouteProfile::ScalarIndex;
  if (!known(marker) || marker.task_sha256().size() != 32 || marker.scope_sha256().size() != 32 ||
      !storage.has_oss() || !storage.oss().tls_enabled() || !known(storage.oss()) ||
      source.provider != ExactObjectRevisionRef::PROVIDER_OSS ||
      (scalar ? encryption.empty() || source.scope_sha256 == marker.scope_sha256()
              : (source.profile != ExactObjectRouteProfile::IcebergWarehouse &&
                 source.profile != ExactObjectRouteProfile::PaimonRetainedSource) ||
                    source.scope_sha256 != marker.scope_sha256())) {
    throw std::invalid_argument("Managed OSS Parquet role differs from the original object scope");
  }
  requireExclusiveOssRead(storage, ObjectStoreExecutionBinding::kQualifiedManagedOssParquetReadFieldNumber);
}

static std::pair<ExactObjectRoute, std::string> resolveExactObjectRoute(const ExactObjectRouteIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant,
    std::string_view encryption, std::string_view kmsKey) {
  if ((source.profile == ExactObjectRouteProfile::OrdinarySource) != source.root_uri.empty()) {
    throw std::invalid_argument("Exact object profile requires its original root");
  }
  if (!storage.has_catalog() || !known(storage) || !known(storage.catalog())) {
    throw std::invalid_argument("Exact source requires a known local storage binding");
  }
  if (storage.has_qualified_managed_oss_parquet_read()) {
    requireManagedOssParquetRoute(source, storage, encryption);
  }
  if (storage.has_oss() && storage.has_qualified_lance_scalar_read()) {
    requireExclusiveOssRead(storage, ObjectStoreExecutionBinding::kQualifiedLanceScalarReadFieldNumber);
    if (source.profile != ExactObjectRouteProfile::ManagedSource || encryption.empty()) {
      throw std::invalid_argument("OSS scalar credentials require their encrypted original Lance source");
    }
  }
  if (storage.catalog().SerializeAsString() != source.catalog) {
    throw std::invalid_argument("Exact source differs from the local catalog");
  }
  if (!boundedExactObjectField(tenant, 4096) || storage.tenant_id() != tenant) {
    throw std::invalid_argument("Exact source differs from the local tenant");
  }
  if (storage.has_s3() == storage.has_oss()) {
    throw std::invalid_argument("Exact source requires one local provider");
  }
  const auto [bucket, warehousePrefix] = requireExactObjectLocation(source.provider, storage.warehouse_uri(), true);
  const auto [objectBucket, key] = requireExactObjectLocation(source.provider, source.uri, false);
  if (warehousePrefix.empty() && source.root_uri.empty()) {
    throw std::invalid_argument("Exact source requires a nonempty version scope");
  }
  std::string_view prefix = warehousePrefix;
  if (source.profile == ExactObjectRouteProfile::IcebergExternalRead ||
      source.profile == ExactObjectRouteProfile::PaimonExternalRead) {
    if (source.provider != ExactObjectRevisionRef::PROVIDER_OSS || !storage.has_oss() ||
        !storage.oss().tls_enabled() || source.root_uri != storage.warehouse_uri() || warehousePrefix.empty()) {
      throw std::invalid_argument("External Iceberg requires its literal original OSS route");
    }
  } else if (!source.root_uri.empty()) {
    const auto [rootBucket, rootPrefix] = requireExactObjectLocation(source.provider, source.root_uri, true);
    if (rootBucket != bucket || rootPrefix.empty() ||
        (!warehousePrefix.empty() && !rootPrefix.starts_with(std::string(warehousePrefix) + "/"))) {
      throw std::invalid_argument("Exact object root escapes its catalog warehouse");
    }
    prefix = rootPrefix;
  }
  if (objectBucket != bucket || key != source.object_key
      || (!prefix.empty() && !key.starts_with(std::string(prefix) + "/"))) {
    throw std::invalid_argument("Exact source object escapes its original warehouse");
  }
  ExactObjectRoute route{std::string(bucket), {}, {}, ObjectAddressingMode::VirtualHosted, false};
  auto settings = [&](const auto& value) {
    if (!known(value) || !boundedExactObjectField(value.endpoint(), 4096) || !boundedExactObjectField(value.region(), 4096)
        || !value.endpoint().starts_with(value.tls_enabled() ? "https://" : "http://")) {
      throw std::invalid_argument("Exact source origin or region is incomplete");
    }
    route.endpoint = value.endpoint();
    route.region = value.region();
    route.addressing = value.path_style_access() ? ObjectAddressingMode::PathStyle : ObjectAddressingMode::VirtualHosted;
    route.tls = value.tls_enabled();
  };
  if (source.provider == ExactObjectRevisionRef::PROVIDER_S3 && storage.has_s3()) settings(storage.s3());
  else if (source.provider == ExactObjectRevisionRef::PROVIDER_OSS && storage.has_oss()) {
    const auto& oss = storage.oss();
    settings(oss);
    using Mode = protocol::v2::OssExecutionSettings;
    switch (oss.addressing_mode()) {
      case Mode::ADDRESSING_MODE_UNSPECIFIED: break;
      case Mode::ADDRESSING_MODE_VIRTUAL_HOSTED:
        if (oss.path_style_access()) throw std::invalid_argument("Conflicting OSS addressing mode");
        break;
      case Mode::ADDRESSING_MODE_PATH_STYLE:
        if (!oss.path_style_access()) throw std::invalid_argument("Conflicting OSS addressing mode");
        break;
      case Mode::ADDRESSING_MODE_CNAME:
        if (oss.path_style_access() || !route.tls) throw std::invalid_argument("Conflicting OSS CNAME route");
        route.addressing = ObjectAddressingMode::Cname;
        break;
      default: throw std::invalid_argument("Unknown OSS addressing mode");
    }
  } else throw std::invalid_argument("Exact source provider differs from its actual storage authority");
  std::string framed;
  for (const auto field : std::array<std::string_view, 11>{
      route.cname() ? "pangrova-object-route-v2" : "pangrova-object-route-v1",
      profileName(source.profile),
      exactObjectProviderName(source.provider), bucket, prefix,
      route.endpoint, route.region, prefix, route.cname() ? "cname" : (route.pathStyle() ? "true" : "false"),
      encryption, kmsKey}) {
    frame(framed, field);
  }
  return {std::move(route), digest(framed)};
}

static ExactObjectRoute requireExactObjectRouteImpl(const ExactObjectRouteIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant,
    std::string_view encryption, std::string_view kmsKey) {
  auto [route, expected] = resolveExactObjectRoute(source, storage, tenant, encryption, kmsKey);
  if (source.scope_sha256.size() != expected.size()
      || CRYPTO_memcmp(source.scope_sha256.data(), expected.data(), expected.size()) != 0) {
    throw std::invalid_argument("Exact source original scope differs from actual storage authority");
  }
  return route;
}

ExactObjectRoute requireExactObjectRoute(const ExactObjectRouteIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  if (storage.has_qualified_lance_oss_selected_read() || storage.has_qualified_external_lance_read()) {
    throw std::invalid_argument("Original OSS Dataset read requires its exact selected admission");
  }
  return requireExactObjectRouteImpl(source, storage, tenant, {}, {});
}

namespace {
template <typename Policy>
std::string_view originalOssEncryption(const Policy& policy) {
  std::string_view encryption;
  switch (policy.server_side_encryption()) {
    case protocol::v2::OrdinaryOssWritePolicy::AES256:
      if (!policy.kms_key_id().empty()) {
        throw std::invalid_argument("Unexpected KMS key on original AES256 policy");
      }
      encryption = "AES256";
      break;
    case protocol::v2::OrdinaryOssWritePolicy::KMS:
      if (!boundedExactObjectField(policy.kms_key_id(), 1024)
          || policy.kms_key_id().find(' ') != std::string::npos) {
        throw std::invalid_argument("Original OSS KMS key policy is incomplete");
      }
      encryption = "KMS";
      break;
    default:
      throw std::invalid_argument("Missing original OSS encryption policy");
  }
  return encryption;
}
}  // namespace

ExactObjectRoute requireOrdinaryOssWriteRoute(const ExactObjectRouteIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  if (!storage.has_ordinary_oss_write_policy() || storage.has_qualified_lance_oss_blob_read()
      || storage.has_qualified_lance_oss_blob_write() || storage.has_qualified_lance_oss_selected_read()
      || !storage.has_oss() || storage.has_s3()
      || source.provider != ExactObjectRevisionRef::PROVIDER_OSS
      || source.profile != ExactObjectRouteProfile::ManagedSource) {
    throw std::invalid_argument("Ordinary OSS output requires its original managed write policy");
  }
  const auto& policy = storage.ordinary_oss_write_policy();
  if (!known(policy) || policy.scope_sha256() != source.scope_sha256) {
    throw std::invalid_argument("Ordinary OSS write policy differs from its retained scope");
  }
  const auto encryption = originalOssEncryption(policy);
  return requireExactObjectRouteImpl(source, storage, tenant, encryption, policy.kms_key_id());
}

ExactObjectRoute requireQualifiedOssBlobReadRoute(const ExactObjectRevisionRef& original, std::string_view uri,
    const CatalogExecutionBinding& catalog, std::string_view root, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant) {
  const auto& fingerprint = catalog.configuration_fingerprint();
  if (!storage.has_qualified_lance_oss_blob_read() || storage.has_ordinary_oss_write_policy()
      || storage.has_qualified_lance_oss_blob_write() || storage.has_qualified_lance_oss_selected_read()
      || !storage.has_oss() || storage.has_s3() || original.provider() != ExactObjectRevisionRef::PROVIDER_OSS
      || !validExactObjectRevisionEnvelope(original)
      || !boundedExactObjectField(catalog.catalog_name(), 4096)
      || !boundedExactObjectField(catalog.connector_provider(), 4096)
      || !boundedExactObjectField(catalog.catalog_incarnation_id(), 4096)
      || catalog.catalog_revision() == 0 || catalog.catalog_revision() > INT64_MAX
      || fingerprint.algorithm() != Checksum::ALGORITHM_SHA256 || fingerprint.digest().size() != 32
      || !known(fingerprint) || root.empty() || root.size() > 8192) {
    throw std::invalid_argument("Original OSS Blob requires its independent exact accepted read scope");
  }
  const auto& policy = storage.qualified_lance_oss_blob_read();
  if (!known(policy) || policy.request_sha256().size() != 32
      || policy.scope_sha256() != original.scope_sha256()) {
    throw std::invalid_argument("Original OSS Blob local read policy differs from its accepted member");
  }
  const auto encryption = originalOssEncryption(policy);
  const auto catalogBytes = catalog.SerializeAsString();
  return requireExactObjectRouteImpl({original.provider(), uri, original.object_key(), original.scope_sha256(),
      catalogBytes, root, ExactObjectRouteProfile::ManagedSource}, storage, tenant,
      encryption, policy.kms_key_id());
}

ExactObjectRoute requireQualifiedOssBlobResultRoute(const ExactObjectRevisionRef& original, std::string_view uri,
    const CatalogExecutionBinding& catalog, std::string_view root, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant) {
  const auto& fingerprint = catalog.configuration_fingerprint();
  if (!storage.has_qualified_lance_retained_blob_result() || storage.has_qualified_lance_oss_blob_read()
      || storage.has_ordinary_oss_write_policy()
      || storage.has_qualified_lance_oss_blob_write() || storage.has_qualified_lance_oss_selected_read()
      || !storage.has_oss() || storage.has_s3() || original.provider() != ExactObjectRevisionRef::PROVIDER_OSS
      || !validExactObjectRevisionEnvelope(original)
      || !boundedExactObjectField(catalog.catalog_name(), 4096)
      || !boundedExactObjectField(catalog.connector_provider(), 4096)
      || !boundedExactObjectField(catalog.catalog_incarnation_id(), 4096)
      || catalog.catalog_revision() == 0 || catalog.catalog_revision() > INT64_MAX
      || fingerprint.algorithm() != Checksum::ALGORITHM_SHA256 || fingerprint.digest().size() != 32
      || !known(fingerprint) || root.empty() || root.size() > 8192) {
    throw std::invalid_argument("Retained OSS Blob result requires its independent exact accepted read scope");
  }
  const auto& marker = storage.qualified_lance_retained_blob_result();
  const auto& policy = marker.oss_read_scope();
  if (!marker.has_oss_read_scope() || !known(marker) || !known(policy)
      || marker.task_sha256().size() != 32 || marker.detail_sha256().size() != 32
      || marker.dataset_manifest_sha256().size() != 32
      || marker.exact_revision_scope_sha256() != original.scope_sha256()) {
    throw std::invalid_argument("Retained OSS Blob result local read policy differs from its accepted member");
  }
  const auto encryption = originalOssEncryption(policy);
  const auto catalogBytes = catalog.SerializeAsString();
  return requireExactObjectRouteImpl({original.provider(), uri, original.object_key(), original.scope_sha256(),
      catalogBytes, root, ExactObjectRouteProfile::ManagedSource}, storage, tenant,
      encryption, policy.kms_key_id());
}

ExactObjectRoute requireExternalLanceReadRoute(const protocol::v2::ExternalLanceReadRegistration& observed,
    const protocol::v2::LanceReadObjectReceipt& receipt, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::string_view admission) {
  const auto& marker = storage.qualified_external_lance_read();
  const auto& revision = receipt.revision();
  if (!storage.has_qualified_external_lance_read() || !storage.has_oss() || storage.has_s3()
      || storage.has_ordinary_oss_write_policy() || storage.has_qualified_lance_oss_selected_read()
      || storage.has_qualified_lance_oss_blob_read() || storage.has_qualified_lance_oss_blob_write()
      || storage.has_qualified_paimon_oss_logical_read() || storage.has_qualified_lance_scalar_read()
      || storage.has_qualified_lance_official_index_read() || storage.has_qualified_lance_realtime_history_read()
      || storage.has_qualified_external_paimon_read() || storage.has_qualified_iceberg_equality_read()
      || storage.has_qualified_generated_value_output() || storage.has_qualified_native_index_output()
      || storage.qualified_native_index_reads_size() != 0 || storage.qualified_generated_values_reads_size() != 0
      || storage.has_qualified_lance_retained_blob_result() || !storage.oss().tls_enabled()
      || !known(marker) || !known(observed) || admission.size() != 32 || marker.task_sha256() != admission
      || !observed.has_catalog() || !known(observed.catalog()) || observed.catalog().connector_provider() != "lance"
      || observed.external_root() != storage.warehouse_uri() || observed.tenant_id() != tenant
      || observed.registration_id().empty() || observed.version() == 0
      || marker.registration_sha256().size() != 32 || marker.registration_sha256() != observed.registration_sha256()
      || marker.evidence_sha256().size() != 32 || marker.evidence_sha256() != observed.evidence_sha256()
      || marker.closure_sha256().size() != 32 || marker.closure_sha256() != observed.closure_sha256()
      || !known(receipt) || !validExactObjectRevisionEnvelope(revision) || !revision.size_bytes()
      || revision.provider() != ExactObjectRevisionRef::PROVIDER_OSS
      || marker.scope_sha256() != observed.exact_revision_scope_sha256()
      || marker.scope_sha256() != revision.scope_sha256()) {
    throw std::invalid_argument("External Lance read requires its own immutable observation and original OSS grant");
  }
  const auto uri = observed.dataset_uri() + "/" + receipt.relative_path();
  const auto catalog = observed.catalog().SerializeAsString();
  return requireExactObjectRouteImpl({revision.provider(), uri, revision.object_key(), revision.scope_sha256(),
      catalog, observed.dataset_uri(), ExactObjectRouteProfile::LanceExternalRead}, storage, tenant, {}, {});
}

ExactObjectRoute requireQualifiedOssSelectedReadRoute(const ExactObjectRevisionRef& original, std::string_view uri,
    const CatalogExecutionBinding& catalog, std::string_view root, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::string_view admissionSha256, bool metadataRequest) {
  if (!storage.has_qualified_lance_oss_selected_read() || !storage.has_oss() || storage.has_s3()
      || storage.has_ordinary_oss_write_policy() || storage.has_qualified_lance_oss_blob_read()
      || storage.has_qualified_lance_oss_blob_write() || storage.has_qualified_paimon_oss_logical_read()
      || storage.has_qualified_lance_scalar_read() || storage.has_qualified_lance_official_index_read()
      || storage.has_qualified_lance_realtime_history_read()
      || original.provider() != ExactObjectRevisionRef::PROVIDER_OSS || !validExactObjectRevisionEnvelope(original)
      || !known(catalog) || catalog.connector_provider() != "lance" || !root.starts_with("oss://")) {
    throw std::invalid_argument("Original OSS Dataset requires its independent exact READ scope");
  }
  const auto& policy = storage.qualified_lance_oss_selected_read();
  const auto& admitted = metadataRequest ? policy.metadata_request_sha256() : policy.task_sha256();
  if (!known(policy) || admissionSha256.size() != 32 || admitted != admissionSha256
      || (metadataRequest ? !policy.has_metadata_request_sha256() : !policy.has_task_sha256())
      || (metadataRequest && !policy.tensor_acceptance_sha256().empty())
      || (!policy.tensor_acceptance_sha256().empty() && policy.tensor_acceptance_sha256().size() != 32)
      || policy.scope_sha256() != original.scope_sha256()) {
    throw std::invalid_argument("Original OSS Dataset storage does not match its immutable read request");
  }
  const auto catalogBytes = catalog.SerializeAsString();
  return requireExactObjectRouteImpl({original.provider(), uri, original.object_key(), original.scope_sha256(),
      catalogBytes, root, ExactObjectRouteProfile::ManagedSource}, storage, tenant,
      originalOssEncryption(policy), policy.kms_key_id());
}

ExactObjectRoute requireQualifiedOssScalarReadRoute(const AcceptedSourceSnapshotRef& accepted,
    const LanceReadObjectReceipt& receipt, const ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::string_view admissionSha256, bool metadataRequest) {
  const auto& marker = storage.qualified_lance_scalar_read();
  const auto& revision = receipt.revision();
  const auto& root = accepted.dataset_uri();
  const auto& catalog = accepted.catalog();
  if (!storage.has_qualified_lance_scalar_read() || !storage.has_oss() || !storage.oss().tls_enabled() ||
      !known(storage.oss()) || !known(marker) || !known(accepted) || !known(receipt) || !known(catalog) ||
      marker.exact_contributors() != 1 || marker.exact_residual() || admissionSha256.size() != 32 ||
      (metadataRequest ? marker.metadata_request_sha256() != admissionSha256 || !marker.task_sha256().empty() ||
          !marker.selection_sha256().empty() || receipt.relative_path() != accepted.manifest_relative_path()
          : marker.task_sha256() != admissionSha256 || !marker.metadata_request_sha256().empty() ||
              marker.selection_sha256().size() != 32) ||
      accepted.tenant_id() != tenant || catalog.connector_provider() != "lance" || !root.starts_with("oss://") ||
      !validExactObjectRevisionEnvelope(revision) || revision.provider() != ExactObjectRevisionRef::PROVIDER_OSS ||
      marker.scope_sha256() != revision.scope_sha256() ||
      marker.scope_sha256() != accepted.exact_revision_scope_sha256()) {
    throw std::invalid_argument("OSS BTree requires its independently admitted original single-segment read");
  }
  const auto catalogBytes = catalog.SerializeAsString();
  return requireExactObjectRouteImpl({revision.provider(), root + "/" + receipt.relative_path(),
      revision.object_key(), revision.scope_sha256(), catalogBytes, root, ExactObjectRouteProfile::ManagedSource},
      storage, tenant, originalOssEncryption(marker), marker.kms_key_id());
}

ExactObjectRoute requireOriginalOssBlobRoute(const OriginalOssBlobRoute& original,
    std::string_view uri, const ObjectStoreExecutionBinding& local, const std::string& tenant) {
  using Role = protocol::v2::QualifiedLanceOssBlobWrite;
  if (!local.has_qualified_lance_oss_blob_write() || local.has_ordinary_oss_write_policy()
      || local.has_qualified_lance_oss_blob_read() || local.has_qualified_lance_oss_selected_read()
      || !local.has_oss() || local.has_s3()
      || original.ownerSha256.size() != 32 || !original.datasetUri.starts_with("oss://")) {
    throw std::invalid_argument("Original OSS Blob CREATE requires its independent local owner");
  }
  const auto& policy = local.qualified_lance_oss_blob_write();
  if (!known(policy) || policy.owner_role() != original.role || policy.request_sha256() != original.ownerSha256
      || policy.scope_sha256().size() != 32 || original.role == Role::OWNER_ROLE_UNSPECIFIED
      || ((original.role == Role::ORIGINAL_INPUT) && !original.input)
      || (original.input && original.role != Role::ORIGINAL_INPUT && original.role != Role::STAGE_PRODUCER)) {
    throw std::invalid_argument("Original OSS Blob caller differs from its immutable local role");
  }
  const auto provider = ExactObjectRevisionRef::PROVIDER_OSS;
  const auto location = requireExactObjectLocation(provider, uri, false);
  const auto catalog = local.catalog().SerializeAsString();
  const auto encryption = originalOssEncryption(policy);
  auto route = requireExactObjectRouteImpl({provider, uri, location.second, policy.scope_sha256(), catalog,
      original.datasetUri, ExactObjectRouteProfile::ManagedSource}, local, tenant, encryption, policy.kms_key_id());
  if (original.input) {
    const auto& input = *original.input;
    if (qualifiedArtifactProvider(input) != provider || input.catalog().SerializeAsString() != catalog) {
      throw std::invalid_argument("Original OSS Blob input differs from its issued generation scope");
    }
    (void)requireExactObjectRouteImpl({provider, uri, location.second, input.exact_revision_scope_sha256(), catalog,
        input.root_uri(), ExactObjectRouteProfile::ArtifactGeneration}, local, tenant, encryption, policy.kms_key_id());
  }
  return route;
}

protocol::v2::ExactObjectRevisionRef::Provider ordinaryFileProviderFromRoot(std::string_view root) {
  const auto provider = root.starts_with("s3://") ? ExactObjectRevisionRef::PROVIDER_S3
      : root.starts_with("oss://") ? ExactObjectRevisionRef::PROVIDER_OSS : ExactObjectRevisionRef::PROVIDER_UNSPECIFIED;
  if (provider == ExactObjectRevisionRef::PROVIDER_UNSPECIFIED) {
    throw std::invalid_argument("Ordinary file root requires its original remote provider");
  }
  (void)requireExactObjectLocation(provider, root, true);
  return provider;
}

protocol::v2::ExactObjectRevisionRef::Provider ordinaryFileProvider(const ObjectStoreExecutionBinding& storage) {
  if (storage.has_qualified_lance_oss_blob_read() || storage.has_qualified_lance_oss_blob_write()
      || storage.has_qualified_lance_oss_selected_read()) {
    throw std::invalid_argument("Independent Blob reads do not supply an ordinary file write lease");
  }
  if (storage.has_s3() && !storage.has_oss() && !storage.has_ordinary_oss_write_policy()) {
    return ExactObjectRevisionRef::PROVIDER_S3;
  }
  if (storage.has_oss() && !storage.has_s3() && storage.has_ordinary_oss_write_policy()) {
    return ExactObjectRevisionRef::PROVIDER_OSS;
  }
  throw std::invalid_argument("Ordinary file requires its admitted exact provider");
}

std::string originalOrdinaryFileScope(const protocol::v2::LanceWriteBinding& original,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  if (!original.has_ordinary_file() || !original.ordinary_file().has_task_attempt() ||
      original.ordinary_file().data_uri().empty() || !original.has_catalog() ||
      original.catalog().connector_provider() != "lance") {
    throw std::invalid_argument("Ordinary scope requires the original admitted file allocation");
  }
  const auto provider = ordinaryFileProvider(storage);
  const auto& uri = original.ordinary_file().data_uri();
  const auto [bucket, key] = requireExactObjectLocation(provider, uri, false);
  (void)bucket;
  const auto catalog = original.catalog().SerializeAsString();
  const auto& root = original.dataset_uri();
  if (provider == ExactObjectRevisionRef::PROVIDER_OSS) {
    const auto& scope = storage.ordinary_oss_write_policy().scope_sha256();
    (void)requireOrdinaryOssWriteRoute({provider, uri, key, scope, catalog, root,
        ExactObjectRouteProfile::ManagedSource}, storage, tenant);
    return scope;
  }
  auto [route, scope] = resolveExactObjectRoute({provider, uri, key, {}, catalog, root,
      ExactObjectRouteProfile::ManagedSource}, storage, tenant, {}, {});
  (void)route;
  return scope;
}

ExactObjectRoute requireOrdinaryFileRoute(const ExactObjectRouteIdentity& original,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  if (original.provider != ordinaryFileProvider(storage) ||
      original.profile != ExactObjectRouteProfile::ManagedSource) {
    throw std::invalid_argument("Ordinary file differs from its admitted managed source provider");
  }
  return original.provider == ExactObjectRevisionRef::PROVIDER_OSS
      ? requireOrdinaryOssWriteRoute(original, storage, tenant)
      : requireExactObjectRoute(original, storage, tenant);
}

ExactObjectRoute requireQualifiedOssArtifactRoute(const ArtifactStorageAuthority& authority,
    std::string_view uri, const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  const auto provider = qualifiedArtifactProvider(authority);
  if (provider != ExactObjectRevisionRef::PROVIDER_OSS || !authority.has_catalog() || !known(authority)
      || storage.has_qualified_lance_oss_blob_read() || storage.has_qualified_lance_oss_blob_write()) {
    throw std::invalid_argument("Expected explicitly qualified OSS artifact authority");
  }
  const auto location = requireExactObjectLocation(provider, uri, false);
  const auto catalog = authority.catalog().SerializeAsString();
  return requireExactObjectRoute({provider, uri, location.second, authority.exact_revision_scope_sha256(),
      catalog, authority.root_uri(), ExactObjectRouteProfile::ArtifactGeneration}, storage, tenant);
}

ExactObjectRoute requireRetainedExactObjectRoute(const ExactObjectRevisionRef& original, std::string_view uri,
    const CatalogExecutionBinding& catalog, std::string_view root, ExactObjectRouteProfile profile,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  const auto& fingerprint = catalog.configuration_fingerprint();
  if (!validExactObjectRevisionEnvelope(original)
      || !boundedExactObjectField(catalog.catalog_name(), 4096)
      || !boundedExactObjectField(catalog.connector_provider(), 4096)
      || !boundedExactObjectField(catalog.catalog_incarnation_id(), 4096)
      || catalog.catalog_revision() == 0 || catalog.catalog_revision() > INT64_MAX
      || fingerprint.algorithm() != Checksum::ALGORITHM_SHA256 || fingerprint.digest().size() != 32
      || !known(fingerprint)
      || (profile != ExactObjectRouteProfile::ArtifactGeneration && profile != ExactObjectRouteProfile::ManagedSource
          && profile != ExactObjectRouteProfile::ScalarIndex)
      || root.empty() || root.size() > 8192) {
    throw std::invalid_argument("Invalid exact retained object authority");
  }
  const auto catalogBytes = catalog.SerializeAsString();
  const ExactObjectRouteIdentity selected{original.provider(), uri, original.object_key(),
      original.scope_sha256(), catalogBytes, root, profile};
  if (profile == ExactObjectRouteProfile::ScalarIndex && original.provider() == ExactObjectRevisionRef::PROVIDER_OSS) {
    const auto& marker = storage.qualified_managed_oss_parquet_read();
    if (!storage.has_qualified_managed_oss_parquet_read()) {
      throw std::invalid_argument("OSS scalar index requires the original managed Parquet role");
    }
    return requireExactObjectRouteImpl(selected, storage, tenant, originalOssEncryption(marker), marker.kms_key_id());
  }
  return requireExactObjectRoute(selected, storage, tenant);
}

}  // namespace pangrova::resource
