// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "engine/resource/FileContentIdentity.h"

#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>

namespace pangrova::resource {

// One existing bounded OSS single-PUT body. OSS Content-MD5 is a provider
// transfer checksum, never the immutable artifact identity. Both passes use
// the same original opened source and the existing exact SHA-256 contract.
class OssVersionedPutBody final {
 public:
  static constexpr uint64_t kMaximumBytes = 64ULL * 1024 * 1024;
  static constexpr size_t kWindowBytes = 64 * 1024;

  OssVersionedPutBody(std::istream& source, const FileContentIdentity& expected,
      std::span<char> scratch, std::function<void()> checkpoint)
      : size_(expected.size), checkpoint_(std::move(checkpoint)),
        content_md5_(inspectMd5(source, expected, scratch, checkpoint_)),
        reader_(source, expected) {}

  uint64_t size() const noexcept { return size_; }
  const std::string& contentMd5() const noexcept { return content_md5_; }
  bool started() const noexcept { return started_; }
  bool complete() const noexcept { return complete_; }

  // The joined provider's receive buffer is also the exact reader's buffer:
  // no whole-object allocation and no intermediate payload copy. Confirm
  // the original SHA-256 and clean EOF BEFORE releasing the final bytes.
  size_t read(std::span<char> destination) {
    if (complete_ || destination.empty()) return 0;
    started_ = true;
    if (checkpoint_) checkpoint_();
    const auto bytes = reader_.readNext(destination.first(std::min(destination.size(), kWindowBytes)));
    if (checkpoint_) checkpoint_();
    if (reader_.remaining() == 0) {
      reader_.finish();
      complete_ = true;
    }
    return bytes.size();
  }

 private:
  static std::string inspectMd5(std::istream& source, const FileContentIdentity& expected,
      std::span<char> scratch, const std::function<void()>& checkpoint) {
    if (expected.size == 0 || expected.size > kMaximumBytes || scratch.empty() ||
        scratch.size() > kWindowBytes) {
      throw std::invalid_argument("Scoped OSS artifact PUT exceeds bounded Native payload");
    }
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!digest || EVP_DigestInit_ex(digest.get(), EVP_md5(), nullptr) != 1) {
      throw std::runtime_error("Cannot initialize OSS artifact Content-MD5");
    }
    copyExactFileContent(source, expected, scratch, [&](std::string_view chunk) {
      if (EVP_DigestUpdate(digest.get(), chunk.data(), chunk.size()) != 1) {
        throw std::runtime_error("Cannot compute OSS artifact Content-MD5");
      }
    }, checkpoint);
    std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(digest.get(), hash.data(), &length) != 1 || length != 16) {
      throw std::runtime_error("Cannot finish OSS artifact Content-MD5");
    }
    std::array<unsigned char, 25> encoded{};
    if (EVP_EncodeBlock(encoded.data(), hash.data(), length) != 24) {
      throw std::runtime_error("Cannot encode OSS artifact Content-MD5");
    }
    rewindFileContent(source);
    return {reinterpret_cast<const char*>(encoded.data()), 24};
  }

  const uint64_t size_;
  const std::function<void()> checkpoint_;
  const std::string content_md5_;
  ExactFilePayloadReader reader_;
  bool started_ = false;
  bool complete_ = false;
};

}  // namespace pangrova::resource
