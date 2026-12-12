#include "engine/resource/oss/OssSdkLease.h"

#include <alibabacloud/oss/OssClient.h>
#include <curl/curl.h>

#include <cstddef>
#include <mutex>
#include <stdexcept>

namespace pangrova::resource {
namespace {
namespace sdk = AlibabaCloud::OSS;

// The SDK-global flag is not protected by the upstream implementation and
// each initialization acquires a libcurl reference. Both OSS provider paths
// use this single state, so destroying one client cannot stop a live peer.
struct SdkState {
  std::mutex mutex;
  size_t owners{0};
};

SdkState& sharedState() {
  static SdkState state;
  return state;
}
}  // namespace

OssSdkLease::OssSdkLease() {
  auto& state = sharedState();
  std::lock_guard lock(state.mutex);
  if (state.owners == 0) {
    if (sdk::IsSdkInitialized()) throw std::logic_error("OSS SDK already has an external owner");
    sdk::InitializeSdk();
    const auto* curl = curl_version_info(CURLVERSION_NOW);
    constexpr int required = CURL_VERSION_SSL | CURL_VERSION_ASYNCHDNS | CURL_VERSION_THREADSAFE;
    if (!curl || (curl->features & required) != required) {
      sdk::ShutdownSdk();
      throw std::runtime_error("Native OSS requires TLS, asynchronous DNS and thread-safe libcurl initialization");
    }
    sdk::SetLogLevel(sdk::LogLevel::LogOff);
    sdk::SetLogCallback(nullptr);
  }
  ++state.owners;
}

OssSdkLease::~OssSdkLease() {
  auto& state = sharedState();
  std::lock_guard lock(state.mutex);
  if (--state.owners == 0) sdk::ShutdownSdk();
}

}  // namespace pangrova::resource
