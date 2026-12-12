// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <utility>
#include <variant>

#include "engine/resource/ArtifactObjectRevision.h"

namespace facebook::velox::memory { class MemoryPool; }
namespace pangrova::resource {
class NativeMultipartJournalFactory;
class TaskObjectReadBudget;
struct NativeMultipartWritePolicy;
}

namespace pangrova::artifact {

// A successful immutable write retains the original provider receipt until
// the reporting boundary. Unversioned content has no reclaimable revision.
class ImmutableArtifactObject final {
 public:
  ImmutableArtifactObject(std::string uri, std::string sha256, uint64_t size)
      : identity_(Unversioned{std::move(uri), std::move(sha256), size}) {}
  explicit ImmutableArtifactObject(const resource::ArtifactObjectRevision& original)
      : identity_(original) {}

  const resource::ArtifactObjectRevision* revision() const noexcept {
    return std::get_if<resource::ArtifactObjectRevision>(&identity_);
  }
  const std::string& uri() const {
    if (const auto* original = revision()) return original->uri();
    return std::get<Unversioned>(identity_).uri;
  }
  const std::string& sha256() const {
    if (const auto* original = revision()) return original->sha256();
    return std::get<Unversioned>(identity_).sha256;
  }
  uint64_t sizeBytes() const {
    if (const auto* original = revision()) return original->size();
    return std::get<Unversioned>(identity_).size;
  }

 private:
  struct Unversioned {
    const std::string uri;
    const std::string sha256;
    const uint64_t size;
  };
  std::variant<Unversioned, resource::ArtifactObjectRevision> identity_;
};

/** Writes a local build output as a content-addressed immutable object. */
class ImmutableArtifactWriter final {
 public:
  static ImmutableArtifactObject putFile(
      const std::string& local_path,
      const std::string& staging_uri,
      const std::string& object_role,
      const std::string& storage_binding = {},
      facebook::velox::memory::MemoryPool* task_pool = nullptr,
      const std::function<void()>& checkpoint = {});

  // Explicit ordered-output composition only. The owning task must supply
  // original encryption and its separate readback allowance; ordinary PUT
  // selection is unchanged until these are admitted by the actual runtime.
  static ImmutableArtifactObject putMultipartFile(
      const std::string& local_path,
      const std::string& staging_uri,
      const std::string& object_role,
      const std::string& storage_binding,
      uint32_t ordinal,
      facebook::velox::memory::MemoryPool* task_pool,
      const resource::NativeMultipartJournalFactory& journals,
      resource::TaskObjectReadBudget& read_budget,
      const resource::NativeMultipartWritePolicy& policy,
      const std::function<void()>& checkpoint);
};

}  // namespace pangrova::artifact
