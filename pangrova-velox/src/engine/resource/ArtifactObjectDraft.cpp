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
    std::string_view role, std::span<char> scratch, const std::function<void()>& checkpoint) {
  if (role.empty()) throw std::invalid_argument("Artifact object role must not be empty");
  if (stagingUri.empty()) throw std::invalid_argument("Artifact staging URI must not be empty");
  auto identity = inspectFileContent(source, scratch, checkpoint);
  if (identity.size == 0) throw FileContentError("Local artifact output is empty");
  std::string uri(stagingUri);
  if (uri.back() != '/') uri.push_back('/');
  uri.append(role).append("-").append(contentHex(identity.sha256)).append(".bin");
  return ArtifactObjectDraft(std::move(uri), std::move(identity));
}

ArtifactObjectDraft ArtifactObjectDraft::inspectReserved(std::istream& source, std::string exactUri,
    const FileContentIdentity& expected, std::span<char> scratch, const std::function<void()>& checkpoint) {
  if (!artifactObjectProviderForUri(exactUri) || expected.sha256.size() != 32 || expected.size == 0 || !checkpoint) {
    throw std::invalid_argument("Original object requires a scoped URI, content identity and live owner");
  }
  auto observed = inspectFileContent(source, scratch, checkpoint);
  if (observed != expected) throw FileContentError("Sealed source differs from original reservation");
  rewindFileContent(source);
  return ArtifactObjectDraft(std::move(exactUri), std::move(observed));
}

bool ArtifactObjectDraft::matches(const ArtifactObjectRevision& revision) const {
  return revision.uri() == uri_ && revision.size() == content_.size
      && revision.sha256() == content_.sha256;
}

}  // namespace pangrova::resource
