// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/ImmutableArtifactWriter.h"

#include <algorithm>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/ScopedArtifactStorage.h"
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"

namespace pangrova::artifact {
namespace {

constexpr size_t kIoChunkBytes = 8U * 1024U * 1024U;

std::string toHex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char value : bytes) {
    result.push_back(digits[value >> 4]);
    result.push_back(digits[value & 0x0f]);
  }
  return result;
}

ImmutableArtifactObject inspectLocal(std::istream& input, const std::string& path) {
  std::string buffer(kIoChunkBytes, '\0');
  auto identity = resource::inspectFileContent(input, {buffer.data(), buffer.size()});
  if (identity.size == 0) {
    throw std::runtime_error("Local artifact output is empty: " + path);
  }
  return {"", std::move(identity.sha256), identity.size};
}

ImmutableArtifactObject inspectRemote(
    const std::shared_ptr<facebook::velox::filesystems::FileSystem>& fs,
    const std::string& uri) {
  auto input = fs->openFileForRead(uri);
  const uint64_t size = input->size();
  if (size == 0) {
    throw std::runtime_error("Immutable artifact object is empty: " + uri);
  }
  resource::FileContentDigest digest;
  std::string buffer(std::min<uint64_t>(kIoChunkBytes, size), '\0');
  for (uint64_t offset = 0; offset < size;) {
    const uint64_t count = std::min<uint64_t>(buffer.size(), size - offset);
    const auto bytes = input->pread(offset, count, buffer.data());
    digest.appendExact(bytes, count);
    offset += count;
  }
  auto identity = digest.finish();
  return {uri, std::move(identity.sha256), identity.size};
}

void verifyExisting(
    const std::shared_ptr<facebook::velox::filesystems::FileSystem>& fs,
    const ImmutableArtifactObject& expected) {
  const auto actual = inspectRemote(fs, expected.uri);
  if (actual.size_bytes != expected.size_bytes ||
      actual.sha256 != expected.sha256) {
    throw std::runtime_error(
        "Content-addressed artifact collision or partial object: " +
        expected.uri);
  }
}

std::string appendPath(std::string base, const std::string& name) {
  if (base.empty()) {
    throw std::invalid_argument("Artifact staging URI must not be empty");
  }
  if (base.back() != '/') {
    base.push_back('/');
  }
  return base + name;
}

}  // namespace

ImmutableArtifactObject ImmutableArtifactWriter::putFile(
    const std::string& local_path,
    const std::string& staging_uri,
    const std::string& object_role,
    const std::string& storage_binding,
    facebook::velox::memory::MemoryPool* task_pool) {
  if (object_role.empty()) {
    throw std::invalid_argument("Artifact object role must not be empty");
  }
  std::ifstream input(local_path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("Cannot open local artifact output: " + local_path);
  }
  auto object = inspectLocal(input, local_path);
  object.uri = appendPath(
      staging_uri, object_role + "-" + toHex(object.sha256) + ".bin");

  if (object.uri.starts_with("s3://") && !storage_binding.empty()) {
    auto storage = resource::openScopedArtifactStorage(resource::ArtifactObjectProvider::S3, storage_binding);
    resource::rewindFileContent(input);
    const auto revision = storage->putVersionedFile(input, object.uri,
        object.size_bytes, object.sha256, task_pool);
    if (revision.provider() != resource::ArtifactObjectProvider::S3 || revision.uri() != object.uri
        || revision.size() != object.size_bytes || revision.sha256() != object.sha256) {
      throw std::logic_error("Existing artifact wire receipt requires the original S3 object identity");
    }
    object.s3_version_id = revision.version();
    return object;
  }
  auto fs = facebook::velox::filesystems::getFileSystem(object.uri, nullptr);
  if (!fs) {
    throw std::runtime_error(
        "No registered filesystem for artifact URI: " + object.uri);
  }
  if (fs->exists(object.uri)) {
    verifyExisting(fs, object);
    return object;
  }

  try {
    facebook::velox::filesystems::FileOptions options;
    options.shouldCreateParentDirectories = true;
    options.shouldThrowOnFileAlreadyExists = true;
    resource::rewindFileContent(input);
    auto output = fs->openFileForWrite(object.uri, options);
    std::string buffer(kIoChunkBytes, '\0');
    resource::copyExactFileContent(input, {object.sha256, object.size_bytes}, {buffer.data(), buffer.size()},
        [&](std::string_view bytes) { output->append(bytes); });
    output->flush();
    output->close();
    if (output->size() != object.size_bytes) {
      throw std::runtime_error("Artifact object size changed during write");
    }
  } catch (const resource::FileContentError&) {
    // Source drift or a local read/digest failure is not a provider-create
    // race. Preserve the failed identity; do not synthesize a receipt.
    throw;
  } catch (...) {
    // A concurrent retry may have won the create-if-absent race. Reuse only
    // when the complete object is byte-identical; otherwise preserve failure.
    if (fs->exists(object.uri)) {
      verifyExisting(fs, object);
      return object;
    }
    throw;
  }
  return object;
}

}  // namespace pangrova::artifact
