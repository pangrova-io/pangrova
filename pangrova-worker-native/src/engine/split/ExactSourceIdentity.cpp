#include "engine/split/ExactSourceIdentity.h"
#include "engine/split/ExactSourceReadGate.h"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <string_view>

#include <openssl/crypto.h>
#include <openssl/evp.h>

namespace pangrova::split {
namespace {
using namespace protocol::v2;

bool known(const google::protobuf::Message& message) {
  return message.GetReflection()->GetUnknownFields(message).empty();
}
bool nonblank(std::string_view value) {
  return std::any_of(value.begin(), value.end(), [](unsigned char c) { return c > 0x20; });
}
bool bounded(std::string_view value, size_t maximum) {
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
std::string_view providerName(ExactObjectRevisionRef::Provider provider) {
  if (provider == ExactObjectRevisionRef::PROVIDER_S3) return "S3";
  if (provider == ExactObjectRevisionRef::PROVIDER_OSS) return "OSS";
  throw std::invalid_argument("Invalid exact source provider");
}
std::string_view providerScheme(ExactObjectRevisionRef::Provider provider) {
  return providerName(provider) == "S3" ? "s3://" : "oss://";
}
bool canonicalKey(std::string_view key) {
  if (!bounded(key, 1024) || key.find_first_of("%\\?# ") != std::string_view::npos) return false;
  for (size_t start = 0;;) {
    const auto end = key.find('/', start);
    const auto segment = key.substr(start, end == std::string_view::npos ? end : end - start);
    if (segment.empty() || segment == "." || segment == "..") return false;
    if (end == std::string_view::npos) return true;
    start = end + 1;
  }
}
std::pair<std::string_view, std::string_view> objectLocation(
    ExactObjectRevisionRef::Provider provider, std::string_view uri, bool root) {
  const auto scheme = providerScheme(provider);
  if (!uri.starts_with(scheme)) throw std::invalid_argument("Invalid exact source provider URI");
  const auto path = uri.substr(scheme.size());
  const auto separator = path.find('/');
  if (separator == std::string_view::npos || separator == 0) {
    throw std::invalid_argument("Missing exact source bucket or key");
  }
  const auto bucket = path.substr(0, separator);
  auto key = path.substr(separator + 1);
  if (root && key.ends_with('/')) key.remove_suffix(1);
  if (!std::all_of(bucket.begin(), bucket.end(), [](unsigned char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-';
      }) || !canonicalKey(key)) {
    throw std::invalid_argument("Invalid canonical exact source bucket or key");
  }
  return {bucket, key};
}
void frame(std::string& output, std::string_view value) {
  if (value.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("Exact source identity field exceeds its wire frame");
  }
  const auto length = static_cast<uint32_t>(value.size());
  for (int shift : {24, 16, 8, 0}) output.push_back(static_cast<char>((length >> shift) & 0xff));
  output.append(value);
}
std::string hex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char byte : bytes) {
    result.push_back(digits[byte >> 4U]);
    result.push_back(digits[byte & 0xf]);
  }
  return result;
}

std::string digest(std::string_view input) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int size = 0;
  if (EVP_Digest(input.data(), input.size(), digest.data(), &size, EVP_sha256(), nullptr) != 1 || size != 32) {
    throw std::runtime_error("Cannot compute exact source split identity");
  }
  return {reinterpret_cast<const char*>(digest.data()), size};
}
std::string identity(const DataSplit& split, const ExactObjectRevisionRef& receipt) {
  std::string input;
  for (const auto& value : std::array<std::string, 13>{
      "pangrova-data-split-exact-v1", split.connector_id(), split.source_id(),
      split.source_snapshot(), split.data_object_id(), split.opaque_location(),
      std::to_string(split.start_offset()), std::to_string(split.length()),
      split.catalog().SerializeAsString(), std::string(providerName(receipt.provider())), hex(receipt.scope_sha256()),
      receipt.object_key(), receipt.version_id()}) {
    frame(input, value);
  }
  frame(input, std::to_string(receipt.size_bytes()));
  return std::string(kExactSourceSplitIdPrefix) + hex(digest(input));
}
}  // namespace

ExactSourceIdentity requireExactSourceIdentity(const DataSplit& split) {
  const auto& catalog = split.catalog();
  const auto& fingerprint = catalog.configuration_fingerprint();
  const auto& receipt = split.exact_source_revision();
  if (!split.has_catalog() || !split.has_exact_source_revision()
      || split.connector_id() != "iceberg" || catalog.connector_provider() != "iceberg"
      || !nonblank(catalog.catalog_name()) || !nonblank(catalog.catalog_incarnation_id())
      || catalog.catalog_revision() == 0 || catalog.catalog_revision() > INT64_MAX
      || fingerprint.algorithm() != Checksum::ALGORITHM_SHA256 || fingerprint.digest().size() != 32
      || !nonblank(split.source_id()) || !known(split) || !known(catalog) || !known(fingerprint)
      || !known(receipt)
      || (receipt.provider() != ExactObjectRevisionRef::PROVIDER_S3
          && receipt.provider() != ExactObjectRevisionRef::PROVIDER_OSS)
      || receipt.scope_sha256().size() != 32 || !receipt.has_size_bytes()
      || !bounded(receipt.version_id(), 1024) || receipt.version_id() == "null"
      || receipt.version_id().find(' ') != std::string::npos) {
    throw std::invalid_argument("Exact source receipt requires its Iceberg storage deployment");
  }
  const auto& detail = split.file_detail();
  const auto& iceberg = detail.iceberg();
  if (!split.has_file_detail() || !detail.has_iceberg() || detail.has_scan_partition()
      || detail.has_physical_file_scan() || detail.has_schema_descriptor_ref() || detail.index_eval_hints_size() != 0
      || detail.file_format() != FILE_FORMAT_PARQUET || !iceberg.delete_files().empty()
      || !known(detail) || !known(iceberg)
      || (iceberg.read_mode() != ICEBERG_READ_MODE_SNAPSHOT
          && iceberg.read_mode() != ICEBERG_READ_MODE_TIME_TRAVEL)
      || iceberg.snapshot_id() <= 0 || iceberg.content() != 0 || iceberg.from_snapshot_id() != 0
      || iceberg.to_snapshot_id() != 0 || split.source_snapshot() != std::to_string(iceberg.snapshot_id())
      || split.data_object_id() != split.opaque_location() || split.start_offset() != 0 || split.length() == 0
      || split.length() > INT64_MAX || split.length() != iceberg.data_file_size_bytes()
      || split.length() != receipt.size_bytes()) {
    throw std::invalid_argument("Exact source receipt requires whole Parquet with one snapshot and no dependent files");
  }
  const auto [bucket, key] = objectLocation(receipt.provider(), split.opaque_location(), false);
  (void)bucket;
  if (key != receipt.object_key()) throw std::invalid_argument("Exact source key differs from its provider URI");
  const auto expected = identity(split, receipt);
  if (split.split_id().size() != expected.size()
      || CRYPTO_memcmp(split.split_id().data(), expected.data(), expected.size()) != 0) {
    throw std::invalid_argument("Exact source identity differs from its retained original version");
  }
  return {receipt.provider(), split.opaque_location(), receipt.object_key(), receipt.version_id(),
      receipt.scope_sha256(), catalog.SerializeAsString(), expected, receipt.size_bytes()};
}

ExactSourceStorageRoute requireExactSourceStorageRoute(const ExactSourceIdentity& source,
    const ObjectStoreExecutionBinding& storage, const std::string& tenant) {
  if (!storage.has_catalog() || !known(storage) || !known(storage.catalog())
      || storage.catalog().SerializeAsString() != source.catalog
      || !bounded(tenant, 4096) || storage.tenant_id() != tenant || storage.has_s3() == storage.has_oss()) {
    throw std::invalid_argument("Exact source differs from the local catalog or tenant authority");
  }
  const auto [bucket, prefix] = objectLocation(source.provider, storage.warehouse_uri(), true);
  const auto [objectBucket, key] = objectLocation(source.provider, source.uri, false);
  if (objectBucket != bucket || key != source.object_key
      || !key.starts_with(std::string(prefix) + "/")) {
    throw std::invalid_argument("Exact source object escapes its original warehouse");
  }
  ExactSourceStorageRoute route{std::string(bucket), {}, {}, ObjectAddressingMode::VirtualHosted, false};
  auto settings = [&](const auto& value) {
    if (!known(value) || !bounded(value.endpoint(), 4096) || !bounded(value.region(), 4096)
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
      "ordinary-source-file-v1", providerName(source.provider), bucket, prefix,
      route.endpoint, route.region, prefix, route.cname() ? "cname" : (route.pathStyle() ? "true" : "false"),
      "", ""}) {
    frame(framed, field);
  }
  const auto expected = digest(framed);
  if (source.scope_sha256.size() != expected.size()
      || CRYPTO_memcmp(source.scope_sha256.data(), expected.data(), expected.size()) != 0) {
    throw std::invalid_argument("Exact source original scope differs from actual storage authority");
  }
  return route;
}

}  // namespace pangrova::split
