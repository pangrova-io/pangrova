#include "JoinedOssOwnerFixture.h"
#include "OrdinaryOssReadFixture.h"
#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/storage/lease/ScopedVersionReadLease.h"
#include "engine/resource/oss/OssScopedVersionReader.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <string>

namespace {
using namespace pangrova::resource;
using Clock = StorageReadLease::Clock;
using namespace std::chrono_literals;
static_assert(PANGROVA_LANCE_C_FFI_ABI_VERSION == 49u);
static_assert(sizeof(LanceCObjectStat) == 5144);
static_assert(offsetof(LanceCObjectStat, version) == 24);
static_assert(offsetof(LanceCObjectStat, etag) == 1048);

int32_t code(RangeStatus status) noexcept { return -static_cast<int32_t>(status); }

struct Owner final {
  Owner(uint16_t port, const char* ca, uint32_t scenario)
      : budget(std::make_shared<TaskObjectReadBudget>(64)),
        lease(std::make_shared<StorageReadLease>(budget, Clock::now() + 2min, 2, kExactReadRangeBytes)),
        reader(ScopedVersionReadLease::open(
            test::oss::fixture("https://127.0.0.1:" + std::to_string(port), true,
                scenario == 0 ? "historical" : "blocked", "old", 4),
            0, lease, [&](const auto& split, const auto& storage, const auto& tenant) {
              return openPrivateOssSourceReader(split, storage, tenant, ca);
            })) {}

  const std::shared_ptr<TaskObjectReadBudget> budget;
  const std::shared_ptr<StorageReadLease> lease;
  const ScopedVersionReadLease reader;
};

int32_t stat(void* opaque, LanceCObjectStat* out) noexcept {
  if (!out) return code(RangeStatus::INVALID_RANGE);
  *out = {};
  if (!opaque) return code(RangeStatus::INVALID_RANGE);
  try {
    const auto observed = static_cast<Owner*>(opaque)->reader.statExact(Clock::now() + 8s);
    if (observed.version.empty() || observed.version.size() > sizeof(out->version) ||
        (observed.etag && observed.etag->size() > sizeof(out->etag))) {
      return code(RangeStatus::RESPONSE);
    }
    LanceCObjectStat value{};
    value.size = observed.size;
    value.last_modified_seconds = observed.lastModified.time_since_epoch().count();
    value.version_len = static_cast<uint32_t>(observed.version.size());
    std::copy(observed.version.begin(), observed.version.end(), value.version);
    if (observed.etag) {
      value.etag_len = static_cast<uint32_t>(observed.etag->size());
      std::copy(observed.etag->begin(), observed.etag->end(), value.etag);
    }
    *out = value;
    return 0;
  } catch (const ScopedRangeReadError& failure) {
    return code(failure.status());
  } catch (...) {
    return code(RangeStatus::TRANSPORT);
  }
}

int32_t read(void* opaque, uint64_t offset, uint8_t* destination, size_t count) noexcept {
  if (!opaque || !destination || count == 0 || count > kExactReadRangeBytes) {
    return code(RangeStatus::INVALID_RANGE);
  }
  std::span<uint8_t> bytes(destination, count);
  try {
    const auto status = static_cast<Owner*>(opaque)->reader.readAt(offset, bytes, Clock::now() + 8s);
    if (status != RangeStatus::OK) std::fill(bytes.begin(), bytes.end(), uint8_t{0});
    return code(status);
  } catch (...) {
    std::fill(bytes.begin(), bytes.end(), uint8_t{0});
    return code(RangeStatus::TRANSPORT);
  }
}

void cancel(void* opaque) noexcept {
  if (opaque) static_cast<Owner*>(opaque)->budget->requestCancel();
}

void close(void* opaque) noexcept {
  if (!opaque) return;
  // This isolated fixture owns a dedicated single-object task; production
  // per-object callbacks only release their reader under the outer task owner.
  std::unique_ptr<Owner> owner(static_cast<Owner*>(opaque));
  owner->budget->requestCancel();
  owner->lease->revokeAndDrain();
  owner->budget->stopAndDrain();
}
}  // namespace

extern "C" int32_t pangrova_joined_owner_fixture_open(uint16_t port, const char* ca, uint32_t scenario,
    LanceCJoinedReadOwner* out) {
  if (!out) return code(RangeStatus::INVALID_RANGE);
  *out = {};
  if (!port || !ca || !*ca || scenario > 1) return code(RangeStatus::INVALID_RANGE);
  try {
    auto owner = std::make_unique<Owner>(port, ca, scenario);
    *out = {owner.release(), &stat, &read, &cancel, &close};
    return 0;
  } catch (const ScopedRangeReadError& failure) {
    return code(failure.status());
  } catch (...) {
    return code(RangeStatus::TRANSPORT);
  }
}

extern "C" int32_t pangrova_joined_owner_fixture_counts(void* opaque, uint64_t* heads,
    uint64_t* payload_calls, uint64_t* requested_bytes, uint64_t* active) {
  if (!opaque || !heads || !payload_calls || !requested_bytes || !active) return code(RangeStatus::INVALID_RANGE);
  *heads = *payload_calls = *requested_bytes = *active = 0;
  try {
    const auto& owner = *static_cast<Owner*>(opaque);
    const auto counters = owner.budget->snapshot();
    const auto activeReads = owner.budget->activeReads();
    *heads = counters.metadata_calls;
    *payload_calls = counters.payload_calls;
    *requested_bytes = counters.requested_bytes;
    *active = activeReads;
    return 0;
  } catch (...) {
    return code(RangeStatus::TRANSPORT);
  }
}
