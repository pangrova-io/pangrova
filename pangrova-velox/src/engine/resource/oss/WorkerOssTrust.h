#pragma once

#include <cstdlib>
#include <stdexcept>
#include <string>
#include <utility>

namespace pangrova::resource {

// Worker-process trust is deployment-owned and immutable during execution.
// This is never a field of a connector/task/storage receipt. Empty uses the
// transport's normal system CA store; hostname and peer checks remain mandatory.
inline std::string workerOssCaBundle(std::string explicitQualificationBundle) {
  if (!explicitQualificationBundle.empty()) return explicitQualificationBundle;
  static const std::string configured = [] {
    const auto* value = std::getenv("PANGROVA_NATIVE_OSS_CA_BUNDLE");
    std::string path = value == nullptr ? std::string{} : std::string{value};
    if (!path.empty() && (path.front() != '/' || path.size() > 4096 ||
        path.find_first_of("\r\n") != std::string::npos)) {
      throw std::invalid_argument("Native OSS Worker CA bundle must be a bounded absolute path");
    }
    return path;
  }();
  return configured;
}

}  // namespace pangrova::resource
