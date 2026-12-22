#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <string>
#include <string_view>
#include <cstring>

namespace pangrova::resource {

// Bounded actual provider PUT completion. A receipt cannot be synthesized
// from the requested object, ETag or a later HEAD.
class OssPutReceipt final {
 public:
  bool observe(std::string_view raw) noexcept {
    constexpr size_t kHeaderLimit = 16 * 1024;
    if (raw.size() > kHeaderLimit - headerBytes_ || admitted_) return false;
    headerBytes_ += raw.size();
    const auto header = trim(raw);
    if (header.starts_with("HTTP/")) {
      const auto separator = header.find(' ');
      if (status_ || separator == header.npos) return false;
      const auto code = trim(header.substr(separator + 1));
      if (code.substr(0, code.find(' ')) != "200") return false;
      status_ = true;
      return true;
    }
    if (!status_) return false;
    if (header.empty()) {
      admitted_ = versionLength_ > 0;
      return admitted_;
    }
    const auto separator = header.find(':');
    if (separator == header.npos || separator == 0 || raw.front() == ' ' || raw.front() == '\t') return false;
    if (equalHeader(header.substr(0, separator), "x-oss-version-id")) {
      const auto value = trim(header.substr(separator + 1));
      if (versionLength_ || value.empty() || value.size() > version_.size() || value == "null"
          || std::any_of(value.begin(), value.end(), [](unsigned char c) { return c <= 32 || c == 127; })) return false;
      std::memcpy(version_.data(), value.data(), value.size());
      versionLength_ = value.size();
    }
    return true;
  }
  bool admitted() const noexcept { return admitted_; }
  std::string version() const { return admitted_ ? std::string(version_.data(), versionLength_) : std::string{}; }

 private:
  static bool equalHeader(std::string_view value, std::string_view lower) noexcept {
    if (value.size() != lower.size()) return false;
    for (size_t i = 0; i < value.size(); ++i) {
      auto c = value[i];
      if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
      if (c != lower[i]) return false;
    }
    return true;
  }
  static std::string_view trim(std::string_view value) noexcept {
    const auto first = value.find_first_not_of(" \t\r\n");
    return first == value.npos ? std::string_view{}
        : value.substr(first, value.find_last_not_of(" \t\r\n") - first + 1);
  }
  std::array<char, 1024> version_{};
  size_t versionLength_ = 0;
  size_t headerBytes_ = 0;
  bool status_ = false;
  bool admitted_ = false;
};

}  // namespace pangrova::resource
