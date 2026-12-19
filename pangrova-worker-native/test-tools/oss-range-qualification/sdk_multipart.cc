// Actual official SDK multipart transport component; not a Native task admission.
#include "engine/resource/oss/OssSdkMultipartClient.h"
#include "engine/resource/oss/OssProviderSession.h"

#include <alibabacloud/oss/OssClient.h>

#include <array>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace sdk = AlibabaCloud::OSS;
using namespace pangrova::resource;

int main(int argc, char** argv) {
  if (argc != 4) return 1;
  const std::string bucket = "test-bucket", key = "native/component-multipart.bin";
  const std::string uri = "oss://" + bucket + "/" + key;
  constexpr uint64_t firstSize = 8 * 1024 * 1024, tailSize = 137;
  const NativeMultipartTarget target{uri, firstSize + tailSize};
  pangrova::protocol::v2::ObjectStoreExecutionBinding storage;
  storage.set_tenant_id("fixture-tenant");
  storage.set_warehouse_uri("oss://" + bucket + "/native");
  auto* catalog = storage.mutable_catalog();
  catalog->set_catalog_name("fixture");
  catalog->set_catalog_incarnation_id("component");
  catalog->set_catalog_revision(1);
  auto* settings = storage.mutable_oss();
  settings->set_endpoint(argv[1]);
  settings->set_region("cn-hangzhou");
  settings->set_access_key("fixture");
  settings->set_secret_key("fixture");
  settings->set_path_style_access(true);
  settings->set_tls_enabled(true);
  auto open = [&] { return openScopedOssMultipartClient(storage, uri, argv[2]); };
  try {
    {
      auto first = open();
      const auto upload = first->begin(target, "AES256");
      auto body = std::make_shared<std::stringstream>(std::string(firstSize, 'a'));
      const auto part = first->uploadPart(upload, 1, body, firstSize);
      // Local qualification only: retain the actual original upload and ETag,
      // not a substitute for the production durable Native task owner.
      std::ofstream receipt(argv[3]);
      receipt << upload.uploadId << "\n" << part.etag << "\n";
      if (!receipt) return 2;
    }
    NativeMultipartUploadReceipt upload{target, {}};
    NativeMultipartPartReceipt firstPart{{}, 1, firstSize, {}};
    std::string version;
    {
      std::ifstream original(argv[3]);
      std::getline(original, upload.uploadId);
      std::getline(original, firstPart.etag);
      firstPart.uploadId = upload.uploadId;
      if (upload.uploadId.empty() || firstPart.etag.empty()) return 3;
      auto second = open();
      auto body = std::make_shared<std::stringstream>(std::string(tailSize, 'b'));
      const auto tail = second->uploadPart(upload, 2, body, tailSize);
      std::array<NativeMultipartPartReceipt, 2> parts{firstPart, tail};
      auto completed = second->complete(upload, parts);
      if (completed.upload != upload || completed.etag.empty() || completed.versionId.empty()) return 4;
      version = completed.versionId;
    }
    {
      OssSdkLease lease;
      sdk::ClientConfiguration config;
      config.verifySSL = true;
      config.caFile = argv[2];
      config.isPathStyle = true;
      config.signatureVersion = sdk::SignatureVersionType::V4;
      sdk::OssClient reader(argv[1], "fixture", "fixture", config);
      reader.SetRegion("cn-hangzhou");
      sdk::GetObjectRequest request(bucket, key);
      request.setVersionId(version);
      auto result = reader.GetObject(request);
      if (!result.isSuccess() || !result.result().Content()) return 5;
      auto input = result.result().Content();
      std::array<char, 64 * 1024> data{};
      uint64_t offset = 0;
      while (input->read(data.data(), data.size()) || input->gcount() > 0) {
        const auto count = static_cast<size_t>(input->gcount());
        for (size_t index = 0; index < count; ++index) {
          if (data[index] != (offset + index < firstSize ? 'a' : 'b')) return 6;
        }
        offset += count;
      }
      if (offset != target.size) return 7;
      std::cout << "OSS_MULTIPART_COMPONENT " << version << " " << offset << "\n";
    }
    // A distinct ordinary uncompleted upload is cancelled by a freshly
    // reopened scoped owner using only its original initiation receipt.
    const NativeMultipartTarget cancelled{"oss://" + bucket + "/native/component-aborted.bin", tailSize};
    NativeMultipartUploadReceipt abandoned{cancelled, {}};
    {
      auto first = openScopedOssMultipartClient(storage, cancelled.uri, argv[2]);
      abandoned = first->begin(cancelled, "AES256");
    }
    {
      auto second = openScopedOssMultipartClient(storage, cancelled.uri, argv[2]);
      second->abort(abandoned);
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 8;
  }
  return 0;
}
