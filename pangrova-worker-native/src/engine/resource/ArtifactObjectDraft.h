// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <functional>
#include <iosfwd>
#include <span>
#include <string>
#include <string_view>

#include "engine/resource/ArtifactObjectRevision.h"
#include "engine/resource/FileContentIdentity.h"

namespace pangrova::resource {

// The pre-write, content-addressed identity of one prepared artifact spool.
// This is neither a storage admission nor a provider receipt. The eventual
// original owner must reserve this exact target before entering its provider.
class ArtifactObjectDraft final {
 public:
  // Inspect the already opened spool with caller-owned bounded scratch. Keep
  // that same stream for the actual transfer; never reopen a filename.
  static ArtifactObjectDraft inspect(std::istream& source, std::string_view stagingUri,
      std::string_view role, std::span<char> scratch, const std::function<void()>& checkpoint = {});

  // Keep an SDK-authored immutable name (for example a Lance fragment). The
  // caller owns the original reservation; this local check grants no I/O.
  static ArtifactObjectDraft inspectReserved(std::istream& source, std::string exactUri,
      const FileContentIdentity& expected, std::span<char> scratch,
      const std::function<void()>& checkpoint);

  const std::string& uri() const noexcept { return uri_; }
  const FileContentIdentity& content() const noexcept { return content_; }

  // Pure equality with a genuine original provider revision, not proof that
  // the backend retained it. The provider owner remains responsible for that.
  bool matches(const ArtifactObjectRevision& revision) const;

 private:
  ArtifactObjectDraft(std::string uri, FileContentIdentity content);

  const std::string uri_;
  const FileContentIdentity content_;
};

}  // namespace pangrova::resource
