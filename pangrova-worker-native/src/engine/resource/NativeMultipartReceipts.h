#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace pangrova::resource {

// Explicit metadata supplied by the original task owner, not authority or
// credentials. Provider-specific interpretation remains with the SDK owner.
struct NativeMultipartWritePolicy {
  std::string encryption;
  std::string kmsKey;
  std::optional<std::string> expectedStorageOwner;
};

// Non-credential original acknowledgements. Reopening these identities is
// not admission to write; the durable task owner must authorize each call.
struct NativeMultipartTarget {
  std::string uri;
  uint64_t size;
  bool operator==(const NativeMultipartTarget&) const = default;
};
struct NativeMultipartUploadReceipt {
  NativeMultipartTarget target;
  std::string uploadId;
  bool operator==(const NativeMultipartUploadReceipt&) const = default;
};
struct NativeMultipartPartReceipt {
  std::string uploadId;
  uint32_t partNumber;
  uint64_t size;
  std::string etag;
  // Transient completion metadata, derived again from the verified spool on resume.
  // It never replaces the journal's upload ID, ordinal, size or original ETag.
  std::string checksumCrc32{};
};
// Completion is the provider's original ACK, not independently verified bytes
// or a publication. The caller must persist it before any readback.
struct NativeMultipartCompletionReceipt {
  NativeMultipartUploadReceipt upload;
  std::string versionId;
  std::string etag;
};

}  // namespace pangrova::resource
