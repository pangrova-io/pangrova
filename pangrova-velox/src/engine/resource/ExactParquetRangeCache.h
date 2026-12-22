#pragma once

#include "engine/compat/NativeFeatureDetection.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/split/ExactSourceIdentity.h"

#if PANGROVA_HAS_VELOX_ASYNC_CACHE
#include "velox/common/base/Exceptions.h"
#include "velox/common/caching/FileIds.h"

#include <folly/String.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace pangrova::resource {

// A private page can be consulted only inside the original ExactSourceReadFile
// operation, after its tenant, route, provider lease and complete range grant are held.
class ExactParquetRangeCache final {
 public:
  static std::shared_ptr<const ExactParquetRangeCache> forOriginal(const split::ExactSourceIdentity& source,
      const std::string& tenant, const TaskObjectReadBudget& budget) {
    if (source.provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_S3 || source.paimon ||
        !source.external_root.empty() || !source.external_registration_sha256.empty() ||
        tenant.empty() || tenant != budget.tenantId() || !facebook::velox::cache::AsyncDataCache::getInstance()) {
      return nullptr;
    }
    // requireExactSourceIdentity verified read_name against the framed connector,
    // catalog, snapshot, canonical path, size, scope, provider key and version.
    FileContentDigest digest;
    digest.append("pangrova:exact-parquet:v1:");
    digest.append(std::to_string(tenant.size()));
    digest.append(":");
    digest.append(tenant);
    digest.append(source.read_name);
    auto key = "pangrova:exact-parquet:v1:" + folly::hexlify<std::string>(digest.finish().sha256);
    return std::shared_ptr<const ExactParquetRangeCache>(
        new ExactParquetRangeCache(std::move(key), tenant, source.provider_version, source.size));
  }

  template <typename Checkpoint>
  void read(uint64_t offset, uint64_t length, char* destination, const ScopedObjectVersionReader& reader,
      TaskObjectReadBudget& budget, TaskObjectReadBudget::Attempt& attempt, const ScopedRangeReadContext& original,
      Checkpoint checkpoint) const {
    checkpoint();
    if (tenant_ != budget.tenantId() || !original.beforeCall || !original.stopped ||
        original.deadline == ScopedRangeReadContext::Clock::time_point::max()) {
      throw ScopedRangeReadError(RangeStatus::AUTHORIZATION);
    }
    requireExactReadRange(size_, offset, length);
    if (!destination || length == 0 || length > kExactReadRangeBytes) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    const auto readOriginal = [&] {
      reader.readRange(offset, length, destination, original);
      attempt.completeCall(length);
      checkpoint();
    };
    auto* cache = facebook::velox::cache::AsyncDataCache::getInstance();
    if (!cache || length < 4096) {
      readOriginal();
      return;
    }
    // Neither extend an approved range to page boundaries nor alias a shorter range.
    // The digest and direct-I/O padding are local. Never charge them as provider bytes.
    // Ranges too large for a framed Velox SSD run remain eligible in RAM only.
    auto* ssd = length <= kRunLimit - kDigestBytes ? cache->ssdCache() : nullptr;
    const auto recordSize = ssd ? alignedSize(length + kDigestBytes) : length;
    const auto name = key_ + (ssd ? ":ssd-v1:" : ":") + std::to_string(length);
    facebook::velox::StringIdLease file(facebook::velox::fileIds(), name);
    const facebook::velox::cache::RawFileCacheKey key{file.id(), offset};
    auto pin = cache->findOrCreate(key, recordSize);
    if (pin.empty()) {
      // A different owner is filling this page. Never borrow its admission or wait past our own deadline.
      readOriginal();
      return;
    }
    auto* page = pin.entry();
    if (page->size() != static_cast<int32_t>(recordSize)) throw ScopedRangeReadError(RangeStatus::RESPONSE);
    const bool exclusive = page->isExclusive();
    facebook::velox::cache::SsdPin saved;
    if (exclusive && ssd) saved = ssd->file(file.id()).find(key);
    const bool filling = exclusive && saved.empty();
    if (filling) {
      // An exception drops the exclusive pin before the unconfirmed bytes become shared.
      readOriginal();
    } else {
      // A hit still needs a positive HEAD of this version under this task's own live credentials.
      // The caller retains its full requested-byte reservation and drain fence on both paths.
      auto metadata = budget.begin(0, TaskObjectReadBudget::Operation::METADATA);
      auto stat = original;
      bool started = false;
      stat.beforeCall = [&] {
        checkpoint();
        metadata.startCall();
        started = true;
      };
      auto observed = reader.statExact(stat);
      if (!started || observed.version != version_ || observed.size != size_) {
        throw ScopedRangeReadError(RangeStatus::RESPONSE);
      }
      metadata.completeCall(0);
    }
    checkpoint();
    if (!saved.empty()) {
      // Keep the RAM entry exclusive until the shard checksum and the binding to
      // this exact range have both passed. A denied HEAD never opens a saved run.
      loadSaved(key, std::move(saved), pin);
      checkpoint();
    }
    auto ranges = page->dataRanges(recordSize);
    if (ssd) {
      const auto identity = name + ":" + std::to_string(offset) + ":";
      frame(ranges, identity, length, filling ? destination : nullptr,
          exclusive && !filling ? &ssd->file(file.id()) : nullptr, key);
    }
    checkpoint();
    uint64_t copied = 0;
    for (auto range : ranges) {
      if (range.size() > length - copied) throw ScopedRangeReadError(RangeStatus::RESPONSE);
      if (filling) {
        std::memcpy(range.data(), destination + copied, range.size());
      } else {
        std::memcpy(destination + copied, range.data(), range.size());
      }
      copied += range.size();
    }
    if (copied != length) throw ScopedRangeReadError(RangeStatus::RESPONSE);
    checkpoint();
    if (exclusive) page->setExclusiveToShared(filling && ssd != nullptr);
    attempt.parquetRangeServed(length, filling);
  }

 private:
  static constexpr uint64_t kDigestBytes = 32;
  static constexpr uint64_t kRunLimit = 1ULL << facebook::velox::cache::SsdRun::kSizeBits;
  static constexpr uint64_t alignedSize(uint64_t size) {
    constexpr uint64_t alignment = 4096;
    return ((size + alignment - 1) / alignment) * alignment;
  }

  static void loadSaved(facebook::velox::cache::RawFileCacheKey key,
      facebook::velox::cache::SsdPin saved, facebook::velox::cache::CachePin& pin) {
    auto* file = saved.file();
    if (saved.run().size() != static_cast<uint32_t>(pin.entry()->size())) {
      file->erase(key);
      throw ScopedRangeReadError(RangeStatus::RESPONSE);
    }
    std::vector<facebook::velox::cache::SsdPin> runs;
    runs.emplace_back(std::move(saved));
    std::vector<facebook::velox::cache::CachePin> pages;
    pages.emplace_back(std::move(pin));
    try {
      file->load(runs, pages);
    } catch (const facebook::velox::VeloxException&) {
      // Reject this attempt, retire the unreadable entry and redact the local path.
      file->erase(key);
      throw ScopedRangeReadError(RangeStatus::RESPONSE);
    }
    pin = std::move(pages.front());
  }

  // Velox checks the stored bytes. This additional digest also rejects a checkpoint
  // that maps an intact run to a different tenant, revision, offset or logical length.
  static void frame(std::vector<folly::Range<char*>>& ranges, const std::string& identity,
      uint64_t length, const char* original, facebook::velox::cache::SsdFile* restored,
      facebook::velox::cache::RawFileCacheKey key) {
    if (ranges.empty() || ranges.front().size() < kDigestBytes) {
      throw ScopedRangeReadError(RangeStatus::RESPONSE);
    }
    auto* header = ranges.front().data();
    ranges.front() = {header + kDigestBytes, ranges.front().size() - kDigestBytes};
    uint64_t remaining = length;
    for (auto& range : ranges) {
      const auto count = std::min<uint64_t>(remaining, range.size());
      if (original && count < range.size()) std::memset(range.data() + count, 0, range.size() - count);
      range = {range.data(), count};
      remaining -= count;
    }
    if (remaining) throw ScopedRangeReadError(RangeStatus::RESPONSE);
    if (!original && !restored) return;  // Already validated before RAM promotion.
    FileContentDigest digest;
    digest.append(identity);
    if (original) {
      digest.append({original, length});
      std::memcpy(header, digest.finish().sha256.data(), kDigestBytes);
    } else {
      for (auto range : ranges) digest.append({range.data(), range.size()});
      if (std::memcmp(header, digest.finish().sha256.data(), kDigestBytes) != 0) {
        restored->erase(key);
        throw ScopedRangeReadError(RangeStatus::RESPONSE);
      }
    }
  }

  ExactParquetRangeCache(std::string key, std::string tenant, std::string version, uint64_t size)
      : key_(std::move(key)), tenant_(std::move(tenant)), version_(std::move(version)), size_(size) {}
  const std::string key_;
  const std::string tenant_;
  const std::string version_;
  const uint64_t size_;
};

}  // namespace pangrova::resource
#endif
