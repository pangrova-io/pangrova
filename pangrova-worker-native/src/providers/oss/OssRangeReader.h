#pragma once
#include <cstdint>
#include <memory>
#include <span>
#include <string>

#include "engine/resource/StorageReadLease.h"

namespace pangrova::protocol::v2 {
class TaskRequest;
}

namespace pangrova::resource {
// Optional exact-read component; public Native provider routing stays gated.
class OssRangeReader final {
 private:
  struct Session;

 public:
  // Credentials and TLS policy are resolved by the Worker, not by a submitted URI.
  OssRangeReader(const protocol::v2::TaskRequest& admitted_task, size_t split_index,
                 std::shared_ptr<StorageReadLease> lease, const std::string& ca_bundle = {});
  class Object final {
   public:
    // Borrow destination exclusively until return. On failure partial bytes are
    // erased; no bytes are valid and callers must never publish the destination.
    RangeStatus readAt(uint64_t offset, std::span<uint8_t> destination,
                       StorageReadLease::Deadline until) const;

   private:
    friend class OssRangeReader;
    Object(std::shared_ptr<const Session> session, std::string key, std::string version, uint64_t size);
    std::shared_ptr<const Session> session_;
    std::string key_, version_;
    uint64_t size_;
  };
  // Only decoded warehouse-relative immutable receipt keys, never signed URLs.
  Object open(const std::string& relative, const std::string& version, uint64_t size) const;

 private:
  std::shared_ptr<const Session> session_;
};
}  // namespace pangrova::resource
