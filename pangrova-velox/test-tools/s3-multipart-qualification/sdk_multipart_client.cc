#include "engine/resource/s3/S3SdkMultipartClient.h"

#include <aws/core/Aws.h>
#ifdef __APPLE__
#include <curl/curl.h>
#include <dlfcn.h>
#endif
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <vector>

#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
#include "pangrova_fs_ffi.h"
#include "pangrova/protocol/v2/task.pb.h"
#include <algorithm>
#include <array>
#include <openssl/sha.h>
#include <memory>
#endif

using pangrova::resource::NativeMultipartTarget;
using pangrova::resource::NativeMultipartTransfer;
using pangrova::resource::S3SdkMultipartClient;

namespace {
#ifdef __APPLE__
void reportCurlTransport() {
  const auto* info = curl_version_info(CURLVERSION_NOW);
  Dl_info image{};
  const auto resolved = dladdr(reinterpret_cast<const void*>(&curl_version_info), &image);
  std::cerr << "Darwin S3 SDK curl library=" << (resolved && image.dli_fname ? image.dli_fname : "unresolved")
            << " version=" << (info && info->version ? info->version : "unknown")
            << " tls=" << (info && info->ssl_version ? info->ssl_version : "unknown") << "\n";
}
#endif

#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
class FilesystemRuntime final {
 public:
  FilesystemRuntime() {
    if (pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION ||
        pangrova_fs_runtime_init() != PANGROVA_FS_OK) {
      throw std::runtime_error("Expected pinned Native filesystem runtime");
    }
  }
  ~FilesystemRuntime() { pangrova_fs_runtime_shutdown(); }
  FilesystemRuntime(const FilesystemRuntime&) = delete;
  FilesystemRuntime& operator=(const FilesystemRuntime&) = delete;
};

using StorageHandle = std::unique_ptr<PangrovaFsS3Storage, decltype(&pangrova_fs_s3_close)>;

StorageHandle openFixtureStorage(const std::string& endpoint, const std::string& warehouse) {
  // Independently decode the exact canonical Worker-local S3 storage binding
  // through the real packaged filesystem ABI, not a test-only provider constructor.
  pangrova::protocol::v2::ObjectStoreExecutionBinding storage;
  storage.set_tenant_id("ordinary-tenant");
  storage.set_warehouse_uri(warehouse);
  auto* catalog = storage.mutable_catalog();
  catalog->set_catalog_name("ordinary");
  catalog->set_catalog_incarnation_id("ordinary-generation");
  catalog->set_catalog_revision(1);
  catalog->set_connector_provider("iceberg");
  auto* s3 = storage.mutable_s3();
  s3->set_endpoint(endpoint);
  s3->set_region("us-east-1");
  s3->set_access_key("fixture-access");
  s3->set_secret_key("fixture-secret");
  s3->set_path_style_access(true);
  s3->set_tls_enabled(true);
  const auto bytes = storage.SerializeAsString();
  StorageHandle owner(pangrova_fs_s3_open(reinterpret_cast<const uint8_t*>(bytes.data()),
      bytes.size()), pangrova_fs_s3_close);
  if (!owner) throw std::runtime_error("Expected canonical original S3 session");
  return owner;
}

void qualifyArtifactPut(const std::string& endpoint) {
  auto owner = openFixtureStorage(endpoint, "s3://fixture-bucket/warehouse");
  using Bytes = std::vector<uint8_t>;
  const Bytes expected{65, 66, 67, 68};
  std::array<unsigned char, SHA256_DIGEST_LENGTH> checksum{};
  if (!SHA256(expected.data(), expected.size(), checksum.data())) {
    throw std::runtime_error("Fixture checksum preparation failed");
  }
  const std::string uri = "s3://fixture-bucket/warehouse/canary.bin";
  const auto put = [&](bool expectSuccess) {
    auto bytes = std::make_unique<Bytes>(expected);
    const PangrovaFsNativePayload payload{bytes->data(), bytes->size(), bytes.get(),
        [](void* value) { delete static_cast<Bytes*>(value); }};
    struct Receipt {
      PangrovaFsBuffer value{};
      ~Receipt() { pangrova_fs_buffer_free(value); }
    } receipt;
    bytes.release();
    const int status = pangrova_fs_artifact_put_versioned(
        owner.get(), uri.c_str(), checksum.data(), payload, &receipt.value);
    if (!expectSuccess) {
      if (status == 0 || receipt.value.data || receipt.value.len != 0) {
        throw std::runtime_error("Duplicate conditional create returned a receipt");
      }
      return;
    }
    if (status != 0 || !receipt.value.data || receipt.value.len != 32) {
      throw std::runtime_error("Rust artifact create did not return expected fixture version");
    }
    const std::string version(reinterpret_cast<const char*>(receipt.value.data), receipt.value.len);
    if (version.find_first_not_of("0123456789abcdef") != std::string::npos) {
      throw std::runtime_error("Rust artifact create returned an invalid fixture version");
    }
    std::cout << "ARTIFACT_VERSION=" << version << '\n';
  };
  put(true);
  put(false);
}

void qualifyOriginal(const std::string& endpoint, const NativeMultipartTarget& target,
    const std::string& originalVersion, const std::string& originalEtag, char first, char tail) {
  auto owner = openFixtureStorage(endpoint, "s3://fixture-bucket/generation");
  using ReaderHandle = std::unique_ptr<PangrovaFsVersionReader, decltype(&pangrova_fs_version_reader_close)>;
  ReaderHandle reader(pangrova_fs_artifact_version_reader_open(owner.get(), target.uri.c_str(),
      originalVersion.c_str(), target.size), pangrova_fs_version_reader_close);
  if (!reader) throw std::runtime_error("Expected original multipart receipt to reopen");
  PangrovaFsObjectStat observed{};
  if (pangrova_fs_version_reader_stat(reader.get(), 10000, &observed) != PANGROVA_FS_OK ||
      observed.size != target.size || observed.version_len != originalVersion.size() ||
      !std::equal(originalVersion.begin(), originalVersion.end(), observed.version) ||
      observed.etag_len != originalEtag.size() ||
      !std::equal(originalEtag.begin(), originalEtag.end(), observed.etag)) {
    throw std::runtime_error("Expected original independently observed object identity");
  }
  std::vector<uint8_t> window(NativeMultipartTransfer::kPartBytes);
  for (uint64_t offset = 0; offset < target.size;) {
    const auto count = static_cast<size_t>(std::min<uint64_t>(window.size(), target.size - offset));
    if (pangrova_fs_version_reader_read(reader.get(), offset, window.data(), count, 10000) != PANGROVA_FS_OK ||
        !std::all_of(window.begin(), window.begin() + count,
            [value = static_cast<uint8_t>(offset == 0 ? first : tail)](uint8_t byte) { return byte == value; })) {
      throw std::runtime_error("Expected independent exact original multipart bytes");
    }
    offset += count;
  }
}
#endif

int qualify(const std::string& endpoint) {
  const S3SdkMultipartClient::Settings settings{
      endpoint, "us-east-1", "fixture-access", "fixture-secret", {}, true,
      "123456789012", "AES256", {}};
  const std::string bucket = "fixture-bucket";
  const std::string key = "generation/original.bin";
  const NativeMultipartTarget target{"s3://" + bucket + "/" + key,
      NativeMultipartTransfer::kPartBytes + 137};
  S3SdkMultipartClient first(settings, bucket, key, target.uri);
  auto upload = first.begin(target, "AES256");
  auto body1 = std::make_shared<std::stringstream>(
      std::string(NativeMultipartTransfer::kPartBytes, 'a'));
  auto part1 = first.uploadPart(upload, 1, body1, NativeMultipartTransfer::kPartBytes);
  // A new scoped SDK client continues exactly the already acknowledged upload.
  S3SdkMultipartClient resumed(settings, bucket, key, target.uri);
  auto body2 = std::make_shared<std::stringstream>(std::string(137, 'b'));
  auto part2 = resumed.uploadPart(upload, 2, body2, 137);
  const auto originalChecksum = part1.checksumCrc32;
  part1.checksumCrc32.clear();
  try {
    resumed.complete(upload, std::vector{part1, part2});
    throw std::runtime_error("Missing part checksum accepted");
  } catch (const std::invalid_argument& error) {
    if (std::string(error.what()) != "Missing S3 multipart part CRC32") throw;
  }
  body1->clear();
  body1->seekg(0);
  part1.checksumCrc32 = resumed.resumedPartChecksum(*body1);
  if (part1.checksumCrc32 != originalChecksum) {
    throw std::runtime_error("Resumed part CRC32 differs");
  }
  auto completion = resumed.complete(upload, std::vector{part1, part2});
  resumed.verifyCompletedPolicy(completion);
  if (completion.upload != upload || completion.versionId != "original-provider-version"
      || completion.etag != "\"complete-original\"") {
    throw std::runtime_error("Expected original exact S3 completion acknowledgement");
  }
  const std::string kmsKey = "generation/kms.bin";
  auto kmsSettings = settings;
  kmsSettings.encryption = "aws:kms";
  kmsSettings.kmsKey = "arn:aws:kms:us-east-1:123456789012:key/fixture-key";
  const NativeMultipartTarget encrypted{"s3://" + bucket + "/" + kmsKey, 137};
  S3SdkMultipartClient kms(kmsSettings, bucket, kmsKey, encrypted.uri);
  auto kmsUpload = kms.begin(encrypted, kmsSettings.encryption, kmsSettings.kmsKey);
  auto kmsBody = std::make_shared<std::stringstream>(std::string(137, 'k'));
  auto kmsPart = kms.uploadPart(kmsUpload, 1, kmsBody, encrypted.size);
  auto kmsCompletion = kms.complete(kmsUpload, std::vector{kmsPart});
  kms.verifyCompletedPolicy(kmsCompletion);
  bool rejected = false;
  try {
    kms.verifyCompletedPolicy(kmsCompletion);
  } catch (const std::runtime_error& error) {
    if (std::string(error.what()) != "S3 multipart acknowledgement does not report its original encryption") throw;
    rejected = true;
  }
  if (!rejected) throw std::runtime_error("Missing KMS evidence accepted");
  if (kmsCompletion.upload != kmsUpload || kmsCompletion.versionId != "kms-provider-version") {
    throw std::runtime_error("Expected original KMS-encrypted S3 completion acknowledgement");
  }
  const std::string canceledKey = "generation/canceled.bin";
  const NativeMultipartTarget canceled{"s3://" + bucket + "/" + canceledKey, 137};
  S3SdkMultipartClient canceledClient(settings, bucket, canceledKey, canceled.uri);
  auto canceledUpload = canceledClient.begin(canceled, "AES256");
  canceledClient.abort(canceledUpload);
#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
  qualifyOriginal(endpoint, target, completion.versionId, completion.etag, 'a', 'b');
  qualifyOriginal(endpoint, encrypted, kmsCompletion.versionId, kmsCompletion.etag, 'k', 'k');
  std::cout << "PASS packaged Native filesystem opened original S3 versions and bytes\n";
#endif
  std::cout << "PASS actual official S3 SDK original multipart + independent abort observation "
            << completion.versionId << "\n";
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
  if (argc != 2 && !(argc == 3 && std::string_view(argv[2]) == "--artifact-only")) return 1;
#else
  if (argc != 2) return 1;
#endif
  // The standalone test owns the actual SDK lifecycle. Production retains
  // the existing Velox S3 initialization/shutdown owner.
  Aws::SDKOptions options;
  Aws::InitAPI(options);
  int result = 0;
  try {
#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
    FilesystemRuntime runtime;
#endif
#ifdef PANGROVA_S3_QUALIFY_NATIVE_READBACK
    if (argc == 3 && std::string_view(argv[2]) == "--artifact-only") {
      qualifyArtifactPut(argv[1]);
    } else
#endif
    {
      result = qualify(argv[1]);
    }
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << "\n";
#ifdef __APPLE__
    reportCurlTransport();
#endif
    result = 2;
  }
  Aws::ShutdownAPI(options);
  return result;
}
