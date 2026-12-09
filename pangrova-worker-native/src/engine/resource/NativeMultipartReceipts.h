#pragma once

#include <cstdint>
#include <string>

namespace pangrova::resource {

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
};
// Completion is the provider's original ACK, not independently verified bytes
// or a publication. The caller must persist it before any readback.
struct NativeMultipartCompletionReceipt {
  NativeMultipartUploadReceipt upload;
  std::string versionId;
  std::string etag;
};

}  // namespace pangrova::resource
