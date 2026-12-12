// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <iosfwd>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

#include <openssl/evp.h>

namespace pangrova::resource {

// An unconfirmed content identity must not be converted into an acknowledgment
// by a generic provider-create/retry recovery path.
class FileContentError final : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

struct FileContentIdentity {
  std::string sha256;
  uint64_t size;
  bool operator==(const FileContentIdentity&) const = default;
};

// Incremental identity of precisely the bytes returned to a caller. Backend
// acknowledgments and version ownership remain with their provider adapter.
class FileContentDigest final {
 public:
  FileContentDigest();
  void append(std::string_view bytes);
  void appendExact(std::string_view bytes, uint64_t expectedSize);
  FileContentIdentity finish();

 private:
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context_;
  uint64_t size_ = 0;
};

// Sequential second pass over the original, already opened source. The caller
// supplies each bounded destination; this reader owns only the incremental
// identity. A returned window is valid until its caller reuses that buffer.
// A private multipart consumer could join one part at a time, but only a
// successful finish proves the complete payload (not storage publication).
class ExactFilePayloadReader final {
 public:
  ExactFilePayloadReader(std::istream& source, const FileContentIdentity& expected);
  ExactFilePayloadReader(const ExactFilePayloadReader&) = delete;
  ExactFilePayloadReader& operator=(const ExactFilePayloadReader&) = delete;

  uint64_t remaining() const noexcept { return remaining_; }
  std::string_view readNext(std::span<char> destination);
  void finish();

 private:
  std::istream& source_;
  const FileContentIdentity expected_;
  FileContentDigest digest_;
  uint64_t remaining_;
  bool open_ = true;
};

// The caller owns the opened source and bounded scratch. Only a clean EOF
// completes inspection. No whole-file allocation or provider I/O.
FileContentIdentity inspectFileContent(std::istream& source, std::span<char> scratch,
    const std::function<void()>& checkpoint = {});

// A second pass uses the same open source rather than reopening its name.
void rewindFileContent(std::istream& source);

// Fill exactly the caller-owned payload and prove a clean EOF. The provider
// must still check the payload's expected digest before physical publication.
void readExactFileBytes(std::istream& source, std::span<char> destination);

// When the C++ transport owns the final prepared payload, verify its exact
// inspected SHA-256 as well as length and clean EOF before provider I/O.
void readExactFileBytes(std::istream& source, std::span<char> destination,
    const FileContentIdentity& expected);

// Stream no more than the previously inspected length, and only succeed if
// every byte, length and clean EOF still match the original identity. A
// caller checkpoint can stop the current operation before another joined
// window or final payload confirmation; it does not acknowledge publication.
void copyExactFileContent(std::istream& source, const FileContentIdentity& expected,
    std::span<char> scratch, const std::function<void(std::string_view)>& consume,
    const std::function<void()>& checkpoint = {});

// Stream an already selected immutable range source using only caller-owned
// scratch. Each read joins before returning its bytes. The reader owns backend
// admission; checkpoint belongs to the caller, and consume owns private output.
// Only a complete exact digest can complete the copy.
void copyExactFileRanges(const FileContentIdentity& expected, std::span<char> scratch,
    const std::function<std::string_view(uint64_t, std::span<char>)>& read,
    const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint);

}  // namespace pangrova::resource
