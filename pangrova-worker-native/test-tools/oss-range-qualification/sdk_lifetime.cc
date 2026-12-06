// Isolated lifecycle qualification against the same official SDK as both
// Native OSS provider paths. No provider requests or credentials.
#include "engine/resource/oss/OssSdkLease.h"
#include "engine/resource/oss/OssSdkSigner.h"

#include <alibabacloud/oss/OssClient.h>
#include <curl/curl.h>

#include <ctime>
#include <future>
#include <memory>
#include <stdexcept>

namespace sdk = AlibabaCloud::OSS;
using pangrova::resource::OssSdkLease;
using pangrova::resource::OssSdkSigner;

int main() {
  if (sdk::IsSdkInitialized() || curl_global_init(CURL_GLOBAL_ALL) != CURLE_OK) return 1;
  struct CurlOwner { ~CurlOwner() { curl_global_cleanup(); } } global;
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> peer(curl_easy_init(), curl_easy_cleanup);
  if (!peer) return 2;

  for (int generation = 0; generation < 2; ++generation) {
    auto first = std::async(std::launch::async, [] { return std::make_unique<OssSdkLease>(); });
    auto second = std::make_unique<OssSdkLease>();
    auto other = first.get();
    if (!sdk::IsSdkInitialized()) return 3;
    if (generation == 0) second.reset();
    else other.reset();
    if (!sdk::IsSdkInitialized()) return 4;
    other.reset();
    second.reset();
    if (sdk::IsSdkInitialized()) return 5;
  }
  // Construct independent source and artifact signers using the same owner
  // class. Only local SDK request generation is used; no network I/O.
  auto openSigner = [] {
    return std::make_unique<OssSdkSigner>("https://oss-cn-hangzhou.aliyuncs.com",
        "cn-hangzhou", "local-test-key", "local-test-secret", "", false, false);
  };
  for (int generation = 0; generation < 2; ++generation) {
    auto pending = std::async(std::launch::async, openSigner);
    auto source = openSigner();
    auto artifact = pending.get();
    if (!sdk::IsSdkInitialized()) return 6;
    sdk::GeneratePresignedUrlRequest read("local-test-bucket", "fixture.bin", sdk::Http::Get);
    sdk::GeneratePresignedUrlRequest put("local-test-bucket", "fixture.bin", sdk::Http::Put);
    read.setExpires(std::time(nullptr) + 30);
    put.setExpires(std::time(nullptr) + 30);
    if (!source->sign(read) || !artifact->sign(put)) return 7;
    if (generation == 0) {
      source.reset();
      if (!sdk::IsSdkInitialized() || !artifact->sign(put)) return 8;
    } else {
      artifact.reset();
      if (!sdk::IsSdkInitialized() || !source->sign(read)) return 9;
    }
    source.reset();
    artifact.reset();
    if (sdk::IsSdkInitialized()) return 10;
  }
  return curl_easy_setopt(peer.get(), CURLOPT_CONNECT_ONLY, 1L) == CURLE_OK ? 0 : 11;
}
