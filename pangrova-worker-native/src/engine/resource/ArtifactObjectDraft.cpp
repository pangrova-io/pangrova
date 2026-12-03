// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/ArtifactObjectDraft.h"

#include <stdexcept>
#include <utility>

namespace pangrova::resource {
namespace {

std::string contentHex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char value : bytes) {
    result.push_back(digits[value >> 4]);
    result.push_back(digits[value & 0x0f]);
  }
  return result;
}

}  // namespace

ArtifactObjectDraft::ArtifactObjectDraft(std::string uri, FileContentIdentity content)
    : uri_(std::move(uri)), content_(std::move(content)) {}

ArtifactObjectDraft ArtifactObjectDraft::inspect(std::istream& source, std::string_view stagingUri,
    std::string_view role, std::span<char> scratch) {
  if (role.empty()) throw std::invalid_argument("Artifact object role must not be empty");
  if (stagingUri.empty()) throw std::invalid_argument("Artifact staging URI must not be empty");
  auto identity = inspectFileContent(source, scratch);
  if (identity.size == 0) throw FileContentError("Local artifact output is empty");
  std::string uri(stagingUri);
  if (uri.back() != '/') uri.push_back('/');
  uri.append(role).append("-").append(contentHex(identity.sha256)).append(".bin");
  return ArtifactObjectDraft(std::move(uri), std::move(identity));
}

bool ArtifactObjectDraft::matches(const ArtifactObjectRevision& revision) const {
  return revision.uri() == uri_ && revision.size() == content_.size
      && revision.sha256() == content_.sha256;
}

}  // namespace pangrova::resource
