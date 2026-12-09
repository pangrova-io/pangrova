#include "engine/resource/s3/S3SdkMultipartClient.h"

#include <aws/core/Aws.h>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <vector>

using pangrova::resource::NativeMultipartTarget;
using pangrova::resource::NativeMultipartTransfer;
using pangrova::resource::S3SdkMultipartClient;

namespace {
int qualify(const std::string& endpoint, const std::string& ca) {
  const S3SdkMultipartClient::Settings settings{
      endpoint, "us-east-1", "fixture-access", "fixture-secret", {}, ca, true,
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
  auto completion = resumed.complete(upload, std::vector{part1, part2});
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
  if (kmsCompletion.upload != kmsUpload || kmsCompletion.versionId != "kms-provider-version") {
    throw std::runtime_error("Expected original KMS-encrypted S3 completion acknowledgement");
  }
  const std::string canceledKey = "generation/canceled.bin";
  const NativeMultipartTarget canceled{"s3://" + bucket + "/" + canceledKey, 137};
  S3SdkMultipartClient canceledClient(settings, bucket, canceledKey, canceled.uri);
  auto canceledUpload = canceledClient.begin(canceled, "AES256");
  canceledClient.abort(canceledUpload);
  std::cout << "PASS actual official S3 SDK original multipart + independent abort observation "
            << completion.versionId << "\n";
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 3) return 1;
  // The standalone test owns the actual SDK lifecycle. Production retains
  // the existing Velox S3 initialization/shutdown owner.
  Aws::SDKOptions options;
  Aws::InitAPI(options);
  int result = 0;
  try {
    result = qualify(argv[1], argv[2]);
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << "\n";
    result = 2;
  }
  Aws::ShutdownAPI(options);
  return result;
}
