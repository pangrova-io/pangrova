// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/ImmutableArtifactWriter.h"

#include <algorithm>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/NativeMultipartTransfer.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/local/LocalArtifactPublication.h"
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::artifact {
namespace {

constexpr size_t kIoChunkBytes = 8U * 1024U * 1024U;

// Only a provider operation failure can enter the existing content-addressed
// recovery path. A stopped task or an incomplete original source must never
// be converted into a successful provider-created object by that fallback.
struct ProviderWriteFailure {
  std::exception_ptr cause;
};

template <typename Operation>
decltype(auto) writeToProvider(Operation&& operation) {
  try {
    return std::forward<Operation>(operation)();
  } catch (const resource::FileContentError&) {
    throw;
  } catch (...) {
    throw ProviderWriteFailure{std::current_exception()};
  }
}

template <typename Operation>
auto withFileScratch(facebook::velox::memory::MemoryPool* task_pool, uint64_t bytes,
    Operation&& operation) {
  auto owner = task_pool ? task_pool->shared_from_this() :
      std::shared_ptr<facebook::velox::memory::MemoryPool>{};
  return resource::withRetainedPoolScratch(std::move(owner), bytes,
      std::forward<Operation>(operation));
}

ImmutableArtifactObject inspectRemote(
    const std::shared_ptr<facebook::velox::filesystems::FileSystem>& fs,
    const std::string& uri, facebook::velox::memory::MemoryPool* task_pool,
    const std::function<void()>& checkpoint) {
  if (checkpoint) checkpoint();
  auto input = fs->openFileForRead(uri);
  const uint64_t size = input->size();
  if (size == 0) {
    throw std::runtime_error("Immutable artifact object is empty: " + uri);
  }
  resource::FileContentDigest digest;
  withFileScratch(task_pool, std::min<uint64_t>(kIoChunkBytes, size), [&](std::span<char> buffer) {
    for (uint64_t offset = 0; offset < size;) {
      if (checkpoint) checkpoint();
      const uint64_t count = std::min<uint64_t>(buffer.size(), size - offset);
      const auto bytes = input->pread(offset, count, buffer.data());
      if (checkpoint) checkpoint();
      digest.appendExact(bytes, count);
      offset += count;
    }
  });
  auto identity = digest.finish();
  if (checkpoint) checkpoint();
  return {uri, std::move(identity.sha256), identity.size};
}

void verifyExisting(
    const std::shared_ptr<facebook::velox::filesystems::FileSystem>& fs,
    const ImmutableArtifactObject& expected, facebook::velox::memory::MemoryPool* task_pool,
    const std::function<void()>& checkpoint) {
  const auto actual = inspectRemote(fs, expected.uri(), task_pool, checkpoint);
  if (actual.sizeBytes() != expected.sizeBytes() ||
      actual.sha256() != expected.sha256()) {
    throw std::runtime_error(
        "Content-addressed artifact collision or partial object: " +
        expected.uri());
  }
}

}  // namespace

ImmutableArtifactObject ImmutableArtifactWriter::putFile(
    const std::string& local_path,
    const std::string& staging_uri,
    const std::string& object_role,
    const std::string& storage_binding,
    facebook::velox::memory::MemoryPool* task_pool,
    const std::function<void()>& checkpoint) {
  std::ifstream input(local_path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("Cannot open local artifact output: " + local_path);
  }
  // Release the inspection window before entering the provider-owned
  // versioned transfer, whose own scoped task scratch must not overlap it.
  const auto draft = withFileScratch(task_pool, kIoChunkBytes, [&](std::span<char> buffer) {
    return resource::ArtifactObjectDraft::inspect(input, staging_uri, object_role, buffer, checkpoint);
  });
  if (const auto provider = resource::artifactObjectProviderForUri(draft.uri());
      provider && !storage_binding.empty()) {
    auto storage = resource::openScopedArtifactStorage(*provider, storage_binding);
    resource::rewindFileContent(input);
    const auto revision = storage->putVersionedFile(input, draft, task_pool, checkpoint);
    return ImmutableArtifactObject(revision);
  }
  const ImmutableArtifactObject object{draft.uri(), draft.content().sha256, draft.content().size};
  if (checkpoint) checkpoint();
  auto fs = facebook::velox::filesystems::getFileSystem(object.uri(), nullptr);
  if (!fs) {
    throw std::runtime_error(
        "No registered filesystem for artifact URI: " + object.uri());
  }
  // The pinned local provider is one registered singleton for both absolute
  // paths and file: URIs. Resolve by that owner rather than by a format or
  // provider-name string; the SDK itself removes the local URI scheme.
  if (facebook::velox::filesystems::isPathSupportedByRegisteredFileSystems("/") &&
      fs == facebook::velox::filesystems::getFileSystem("/", nullptr)) {
    withFileScratch(task_pool, kIoChunkBytes, [&](std::span<char> buffer) {
      resource::publishLocalArtifact(input, std::filesystem::path(fs->extractPath(object.uri())),
          draft.content(), buffer, checkpoint);
    });
    return object;
  }
  if (fs->exists(object.uri())) {
    verifyExisting(fs, object, task_pool, checkpoint);
    return object;
  }

  try {
    facebook::velox::filesystems::FileOptions options;
    options.shouldCreateParentDirectories = true;
    options.shouldThrowOnFileAlreadyExists = true;
    resource::rewindFileContent(input);
    if (checkpoint) checkpoint();
    auto output = writeToProvider([&] { return fs->openFileForWrite(object.uri(), options); });
    withFileScratch(task_pool, kIoChunkBytes, [&](std::span<char> buffer) {
      resource::copyExactFileContent(input, draft.content(), buffer,
          [&](std::string_view bytes) { writeToProvider([&] { output->append(bytes); }); }, checkpoint);
    });
    // The final joined close belongs to the writer. Once it completes, the
    // original acknowledgement reaches its caller without a later callback.
    writeToProvider([&] {
      output->flush();
      output->close();
      if (output->size() != object.sizeBytes()) {
        throw std::runtime_error("Artifact object size changed during write");
      }
    });
  } catch (const ProviderWriteFailure& failure) {
    // A concurrent retry may have won the create-if-absent race. Reuse only
    // when the complete object is byte-identical; otherwise preserve failure.
    if (fs->exists(object.uri())) {
      verifyExisting(fs, object, task_pool, checkpoint);
      return object;
    }
    std::rethrow_exception(failure.cause);
  }
  return object;
}

ImmutableArtifactObject ImmutableArtifactWriter::putMultipartFile(
    const std::string& local_path, const std::string& staging_uri, const std::string& object_role,
    const std::string& storage_binding, uint32_t ordinal, facebook::velox::memory::MemoryPool* task_pool,
    const resource::NativeMultipartJournalFactory& journals, resource::TaskObjectReadBudget& read_budget,
    const resource::NativeMultipartWritePolicy& policy, const std::function<void()>& checkpoint) {
  if (!task_pool || !checkpoint || storage_binding.empty() || policy.encryption.empty()) {
    throw std::invalid_argument("Original multipart publication requires its scoped task resources and encryption");
  }
  checkpoint();
  std::ifstream input(local_path, std::ios::binary);
  if (!input) throw std::runtime_error("Cannot open local multipart artifact output");
  resource::RetainedPoolBuffer<facebook::velox::memory::MemoryPool> owner(
      task_pool->shared_from_this(), resource::NativeMultipartTransfer::kPartBytes);
  std::span<char> buffer(owner.data(), owner.size());
  const auto draft = resource::ArtifactObjectDraft::inspect(input, staging_uri, object_role, buffer, checkpoint);
  const auto provider = resource::artifactObjectProviderForUri(draft.uri());
  if (!provider) throw std::invalid_argument("Multipart artifact requires its version-aware provider");
  auto transport = resource::openScopedMultipartTransport(*provider, storage_binding, draft.uri(), policy);
  auto independent = resource::openScopedArtifactStorage(*provider, storage_binding);
  return ImmutableArtifactObject(resource::NativeMultipartTransfer::publishVerified(
      input, draft, ordinal, buffer, *transport, *independent, read_budget, journals,
      policy.encryption, policy.kmsKey, checkpoint));
}

}  // namespace pangrova::artifact
