// Isolated lifecycle qualification against the same official SDK as both
// Native OSS provider paths. No provider requests or credentials.
#include "engine/resource/oss/OssSdkLease.h"

#include <alibabacloud/oss/OssClient.h>
#include <curl/curl.h>

#include <future>
#include <memory>
#include <stdexcept>

namespace sdk = AlibabaCloud::OSS;
using pangrova::resource::OssSdkLease;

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
  return curl_easy_setopt(peer.get(), CURLOPT_CONNECT_ONLY, 1L) == CURLE_OK ? 0 : 6;
}
