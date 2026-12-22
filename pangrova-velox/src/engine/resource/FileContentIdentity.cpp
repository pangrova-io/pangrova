// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/FileContentIdentity.h"

#include <algorithm>
#include <array>
#include <istream>
#include <limits>
#include <stdexcept>

#include <openssl/crypto.h>

namespace pangrova::resource {
namespace {

std::streamsize checkedWindow(std::span<char> window) {
  if (window.empty() || window.size() > static_cast<size_t>(std::numeric_limits<std::streamsize>::max())) {
    throw std::invalid_argument("Invalid file-content read window");
  }
  return static_cast<std::streamsize>(window.size());
}

void readExact(std::istream& source, std::span<char> window) {
  if (window.empty()) return;
  const auto count = checkedWindow(window);
  try {
    source.read(window.data(), count);
  } catch (...) {
    throw FileContentError("File content read failed within its exact window");
  }
  if (!source || source.gcount() != count) {
    throw FileContentError("File content ended before its exact read window");
  }
}

void requireCleanEof(std::istream& source) {
  auto next = std::char_traits<char>::eof();
  try {
    next = source.peek();
  } catch (const std::ios_base::failure&) {
    // A caller may enable exceptions on ordinary EOF. It is still clean
    // only when EOF is present and no badbit was observed.
    if (!source.eof() || source.bad()) throw FileContentError("File content EOF check failed");
  } catch (...) {
    throw FileContentError("File content EOF check failed");
  }
  if (next != std::char_traits<char>::eof() || source.bad() || !source.eof()) {
    throw FileContentError("File content exceeds its expected window or did not end cleanly");
  }
}

}  // namespace

FileContentDigest::FileContentDigest() : context_(EVP_MD_CTX_new(), EVP_MD_CTX_free) {
  if (!context_ || EVP_DigestInit_ex(context_.get(), EVP_sha256(), nullptr) != 1) {
    throw FileContentError("Cannot initialize file-content SHA-256");
  }
}

void FileContentDigest::append(std::string_view bytes) {
  if (!context_ || bytes.size() > std::numeric_limits<uint64_t>::max() - size_ ||
      (!bytes.empty() && EVP_DigestUpdate(context_.get(), bytes.data(), bytes.size()) != 1)) {
    throw FileContentError("Cannot update file-content SHA-256");
  }
  size_ += bytes.size();
}

void FileContentDigest::appendExact(std::string_view bytes, uint64_t expectedSize) {
  if (bytes.size() != expectedSize) {
    throw FileContentError("File content read did not return its exact window");
  }
  append(bytes);
}

FileContentIdentity FileContentDigest::finish() {
  std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
  unsigned int length = 0;
  if (!context_ || EVP_DigestFinal_ex(context_.get(), digest.data(), &length) != 1 || length != 32) {
    throw FileContentError("Cannot finalize file-content SHA-256");
  }
  context_.reset();
  return {{reinterpret_cast<const char*>(digest.data()), length}, size_};
}

ExactFilePayloadReader::ExactFilePayloadReader(std::istream& source, const FileContentIdentity& expected)
    : source_(source), expected_(expected), remaining_(expected.size) {
  if (expected.sha256.size() != 32) {
    throw std::invalid_argument("File payload requires an exact content identity");
  }
  if (!source_) throw FileContentError("File content source is not readable");
}

std::string_view ExactFilePayloadReader::readNext(std::span<char> destination) {
  if (!open_) throw FileContentError("File payload reader is no longer active");
  checkedWindow(destination);
  if (remaining_ == 0) return {};
  const auto count = static_cast<size_t>(std::min<uint64_t>(destination.size(), remaining_));
  const auto window = destination.first(count);
  // A failed physical read may consume some bytes; never resume a failed
  // payload reader from an inferred source position.
  open_ = false;
  readExact(source_, window);
  const std::string_view bytes(window.data(), window.size());
  digest_.appendExact(bytes, count);
  remaining_ -= count;
  open_ = true;
  return bytes;
}

void ExactFilePayloadReader::finish() {
  if (!open_) throw FileContentError("File payload reader is no longer active");
  open_ = false;
  if (remaining_ != 0) throw FileContentError("File payload has not been completely consumed");
  requireCleanEof(source_);
  if (digest_.finish() != expected_) {
    throw FileContentError("File content changed after inspection");
  }
}

FileContentIdentity inspectFileContent(std::istream& source, std::span<char> scratch,
    const std::function<void()>& checkpoint) {
  const auto window = checkedWindow(scratch);
  if (!source) throw FileContentError("File content source is not readable");
  FileContentDigest digest;
  for (;;) {
    if (checkpoint) checkpoint();
    try {
      source.read(scratch.data(), window);
    } catch (const std::ios_base::failure&) {
      if (!source.eof() || source.bad()) throw FileContentError("File content inspection read failed");
    } catch (...) {
      throw FileContentError("File content inspection read failed");
    }
    if (checkpoint) checkpoint();
    const auto count = source.gcount();
    // A failed read must never turn the already observed prefix into a
    // successful complete file identity. Check it before using its bytes.
    if (source.bad() || (source.fail() && !source.eof()) || count < 0 || count > window) {
      throw FileContentError("File content inspection did not end cleanly");
    }
    if (count > 0) digest.append({scratch.data(), static_cast<size_t>(count)});
    if (source.eof()) break;
    if (count == 0) throw FileContentError("File content inspection made no progress");
  }
  auto identity = digest.finish();
  if (checkpoint) checkpoint();
  return identity;
}

void rewindFileContent(std::istream& source) {
  try {
    source.clear();
    source.seekg(0, std::ios::beg);
  } catch (...) {
    throw FileContentError("Cannot rewind inspected file content");
  }
  if (!source) throw FileContentError("Cannot rewind inspected file content");
}

void readExactFileBytes(std::istream& source, std::span<char> destination) {
  if (!source) throw FileContentError("File content source is not readable");
  readExact(source, destination);
  requireCleanEof(source);
}

void readExactFileBytes(std::istream& source, std::span<char> destination,
    const FileContentIdentity& expected) {
  if (expected.sha256.size() != 32 || expected.size != destination.size()) {
    throw std::invalid_argument("Prepared file payload differs from its inspected size");
  }
  ExactFilePayloadReader reader(source, expected);
  if (!destination.empty()) reader.readNext(destination);
  reader.finish();
}

void copyExactFileContent(std::istream& source, const FileContentIdentity& expected,
    std::span<char> scratch, const std::function<void(std::string_view)>& consume,
    const std::function<void()>& checkpoint) {
  checkedWindow(scratch);
  if (!consume || expected.sha256.size() != 32) {
    throw std::invalid_argument("File content copy requires an exact identity and consumer");
  }
  ExactFilePayloadReader reader(source, expected);
  while (reader.remaining() != 0) {
    if (checkpoint) checkpoint();
    const auto bytes = reader.readNext(scratch);
    if (checkpoint) checkpoint();
    consume(bytes);
  }
  if (checkpoint) checkpoint();
  reader.finish();
  if (checkpoint) checkpoint();
}

void copyExactFileRanges(const FileContentIdentity& expected, std::span<char> scratch,
    const std::function<std::string_view(uint64_t, std::span<char>)>& read,
    const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
  checkedWindow(scratch);
  if (!read || !consume || !checkpoint || expected.sha256.size() != 32) {
    throw std::invalid_argument("File range copy requires an exact identity, reader and consumer");
  }
  FileContentDigest digest;
  for (uint64_t offset = 0; offset < expected.size;) {
    checkpoint();
    const auto count = static_cast<size_t>(std::min<uint64_t>(scratch.size(), expected.size - offset));
    const auto bytes = read(offset, scratch.first(count));
    checkpoint();
    if (!bytes.data() || bytes.size() != count) {
      throw FileContentError("File content read did not return its exact window");
    }
    digest.appendExact(bytes, count);
    consume(bytes);
    offset += count;
  }
  checkpoint();
  const auto actual = digest.finish();
  if (actual.size != expected.size ||
      CRYPTO_memcmp(actual.sha256.data(), expected.sha256.data(), expected.sha256.size()) != 0) {
    throw FileContentError("File ranges differ from their immutable identity");
  }
  checkpoint();
}

}  // namespace pangrova::resource
