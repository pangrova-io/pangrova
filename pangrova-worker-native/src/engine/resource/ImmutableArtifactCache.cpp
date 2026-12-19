// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/ImmutableArtifactCache.h"
#include "engine/resource/ArtifactCacheCompletionWait.h"
#include "engine/resource/ArtifactCacheBookkeeping.h"
#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/OwnerMemoryResource.h"
#include "engine/resource/TaskBudgetReadFile.h"
#include "engine/resource/TaskObjectReadBudget.h"
#include "engine/resource/ScopedArtifactStorage.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include "velox/common/file/FileSystems.h"
#include "velox/common/file/File.h"

namespace pangrova::resource {
namespace {

constexpr size_t kIoChunkBytes = 8U * 1024U * 1024U;
constexpr std::string_view kObjectSuffix = ".bin";
constexpr size_t kDigestHexLength = 64;
constexpr size_t kKeyLength = 2 * kDigestHexLength;
constexpr std::string_view kLockFile = ".pangrova-artifact-cache.lock";

std::string toHex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(bytes.size() * 2);
  for (unsigned char value : bytes) {
    result.push_back(digits[value >> 4]);
    result.push_back(digits[value & 0x0f]);
  }
  return result;
}

// The materialized path also keys parsed indexes. Never merge reads for equal
// payloads from different tenants, storage authorities or physical objects.
std::string artifactKey(std::string_view tenant, std::string_view authority,
    const protocol::v2::ArtifactObject& object, bool versioned) {
  FileContentDigest identity;
  identity.append("pangrova:artifact-cache:v2:");
  const auto field = [&](std::string_view bytes) {
    identity.append(std::to_string(bytes.size()));
    identity.append(":");
    identity.append(bytes);
  };
  field(tenant);
  field(authority);
  field(object.opaque_uri());
  field(object.checksum().digest());
  if (versioned) field(object.SerializeAsString());
  // The scoped object hash alone does not identify the owner after a
  // restart. Persist a separate opaque tenant partition for warm admission.
  FileContentDigest partition;
  partition.append("pangrova:artifact-tenant:v1:");
  partition.append(tenant);
  return toHex(identity.finish().sha256) + toHex(partition.finish().sha256);
}

std::string inspectLocal(const std::filesystem::path& path, uint64_t expected,
    OwnerMemoryResource& scratch_owner, const std::function<void()>& checkpoint) {
  checkpoint();
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    throw resource::FileContentError("Cannot open cached artifact: " + path.string());
  }
  OwnerVector<char> buffer(std::min<uint64_t>(kIoChunkBytes, expected), &scratch_owner);
  auto identity = resource::inspectFileContent(input, buffer, checkpoint);
  if (identity.size != expected) {
    throw resource::FileContentError("Cached artifact size mismatch: " + path.string());
  }
  return std::move(identity.sha256);
}

bool isLowerHex(char value) {
  return (value >= '0' && value <= '9') ||
      (value >= 'a' && value <= 'f');
}

std::string cacheKey(const std::filesystem::path& path) {
  const auto name = path.filename().string();
  if (name.size() != kKeyLength + kObjectSuffix.size() ||
      name.compare(kKeyLength, kObjectSuffix.size(), kObjectSuffix) != 0 ||
      !std::all_of(name.begin(), name.begin() + kKeyLength, isLowerHex)) {
    return {};
  }
  const auto key = name.substr(0, kKeyLength);
  if (path.parent_path().filename() != key.substr(0, 2)) {
    return {};
  }
  return key;
}

int acquireDirectoryLock(const std::filesystem::path& root) {
  const auto lock_path = root / kLockFile;
  const int descriptor = ::open(
      lock_path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
  if (descriptor < 0) {
    throw std::runtime_error(
        "Cannot open artifact cache ownership lock: " + lock_path.string());
  }
  if (::flock(descriptor, LOCK_EX | LOCK_NB) != 0) {
    ::close(descriptor);
    throw std::runtime_error(
        "Artifact cache directory is already owned by another Worker: " +
        root.string());
  }
  return descriptor;
}

void releaseDirectoryLock(int descriptor) {
  if (descriptor >= 0) {
    (void)::flock(descriptor, LOCK_UN);
    (void)::close(descriptor);
  }
}

}  // namespace

struct ImmutableArtifactCache::State {
  using Entry = ArtifactCacheBookkeeping::Entry;
  using LoadState = ArtifactCacheBookkeeping::LoadState;

  mutable std::mutex mutex;
  std::string root;
  ArtifactCacheBookkeeping book;
  std::atomic<uint64_t> temp_sequence{0};
  int directory_lock{-1};
  bool pending_local_cleanup = false;
};

ImmutableArtifactCache& ImmutableArtifactCache::instance() {
  static ImmutableArtifactCache cache;
  return cache;
}

ImmutableArtifactCache::ImmutableArtifactCache()
    : state_(std::make_unique<State>()) {}

ImmutableArtifactCache::~ImmutableArtifactCache() = default;

void ImmutableArtifactCache::configure(
    std::string root_directory,
    uint64_t capacity_bytes,
    uint64_t tenant_bytes) {
  if (root_directory.empty() || capacity_bytes == 0) {
    throw std::invalid_argument(
        "Artifact cache requires a local directory and positive capacity");
  }
  const auto root = std::filesystem::absolute(root_directory).lexically_normal();
  auto root_text = root.string();
  std::filesystem::create_directories(root);
  struct DirectoryOwner {
    int descriptor;
    ~DirectoryOwner() { releaseDirectoryLock(descriptor); }
  } directory{acquireDirectoryLock(root)};
  std::lock_guard<std::mutex> lock(state_->mutex);
  if (!state_->book.loads().empty()) {
    throw std::logic_error("Cannot reconfigure artifact cache during a load");
  }
  if (!state_->root.empty() || state_->directory_lock >= 0) {
    throw std::logic_error("Artifact cache is already configured");
  }
  state_->book.reset(capacity_bytes, tenant_bytes);
  state_->root = std::move(root_text);
  state_->pending_local_cleanup = false;
  state_->directory_lock = directory.descriptor;
  directory.descriptor = -1;

  struct WarmObject {
    std::string key;
    std::string path;
    uint64_t size;
    std::filesystem::file_time_type modified;
  };
  std::vector<WarmObject> warm_objects;
  try {
    for (const auto& item : std::filesystem::recursive_directory_iterator(root)) {
      if (!item.is_regular_file()) {
        continue;
      }
      const auto name = item.path().filename().string();
      if (name == kLockFile) {
        continue;
      }
      if (name.find(".tmp.") != std::string::npos) {
        std::filesystem::remove(item.path());
        continue;
      }
      const auto key = cacheKey(item.path());
      if (key.empty() || item.path() != root / key.substr(0, 2) / (key + ".bin")) {
        throw std::runtime_error(
            "Artifact cache contains a non-canonical file: " +
            item.path().string());
      }
      warm_objects.push_back(WarmObject{
          key,
          item.path().string(),
          static_cast<uint64_t>(item.file_size()),
          item.last_write_time()});
    }
    std::sort(
        warm_objects.begin(), warm_objects.end(),
        [](const WarmObject& left, const WarmObject& right) {
          return left.modified > right.modified;
        });
    for (const auto& warm : warm_objects) {
      auto owner = warm.key.substr(kDigestHexLength);
      if (warm.size == 0 || !state_->book.fits(warm.size) || !state_->book.fitsTenant(owner, warm.size)) {
        std::filesystem::remove(warm.path);
        continue;
      }
      auto entry = std::make_shared<State::Entry>(warm.key, warm.path, warm.size, std::move(owner));
      state_->book.addWarm(entry);
    }
  } catch (...) {
    state_->book.reset(0);
    state_->root.clear();
    const auto descriptor = state_->directory_lock;
    state_->directory_lock = -1;
    releaseDirectoryLock(descriptor);
    throw;
  }
}

void ImmutableArtifactCache::shutdown() {
  std::lock_guard<std::mutex> lock(state_->mutex);
  // No new Worker may acquire this directory while a task still has a pin.
  state_->book.reset(0);
  state_->root.clear();
  state_->pending_local_cleanup = false;
  const int directory_lock = state_->directory_lock;
  state_->directory_lock = -1;
  releaseDirectoryLock(directory_lock);
}

bool ImmutableArtifactCache::enabled() const {
  std::lock_guard<std::mutex> lock(state_->mutex);
  return !state_->root.empty() && state_->book.capacity() > 0;
}

uint64_t ImmutableArtifactCache::capacityBytes() const {
  std::lock_guard<std::mutex> lock(state_->mutex);
  return state_->book.capacity();
}

uint64_t ImmutableArtifactCache::usedBytes() const {
  std::lock_guard<std::mutex> lock(state_->mutex);
  return state_->book.used();
}

MaterializedArtifact ImmutableArtifactCache::materialize(
    const protocol::v2::ArtifactObject& object,
    uint64_t remaining_object_store_read_bytes,
    std::shared_ptr<resource::TaskObjectReadBudget> task_budget,
    const std::string& storage_binding,
    const std::string& storage_authority,
    std::function<bool()> cancelled,
    OwnerMemoryResource* scratch_owner, const OriginalOssBlobRoute* original_blob) {
  // Only the synchronous load leader allocates a transfer/verification
  // window. Neither a verified cache hit nor a follower owns this scratch.
  auto& scratch = scratch_owner ? *scratch_owner : standaloneHeapResource();
  // The predicate belongs to this caller, never the coalesced load leader.
  const auto stopped = [&] {
    return (task_budget && task_budget->stopped()) || (cancelled && cancelled());
  };
  const auto requireLive = [&] {
    if (stopped()) throw std::runtime_error("Artifact cache materialization cancelled or expired");
  };
  requireLive();
  if (object.opaque_uri().empty() || object.size_bytes() == 0 ||
      !object.has_checksum() ||
      object.checksum().algorithm() !=
          protocol::v2::Checksum::ALGORITHM_SHA256 ||
      object.checksum().digest().size() != 32 ||
      !object.encryption_key_ref().empty()) {
    throw std::invalid_argument(
        "Artifact materialization requires an unencrypted immutable SHA-256 object");
  }
  const std::string expected_digest = object.checksum().digest();
  protocol::v2::ArtifactStorageAuthority authority;
  if (!storage_authority.empty() && !authority.ParseFromString(storage_authority)) {
    throw std::invalid_argument("Artifact requires its original storage authority");
  }
  if (authority.require_s3_version() && object.s3_version_id().empty()) {
    throw std::invalid_argument("Versioned S3 artifact is missing its original provider revision");
  }
  const bool oss = resource::isQualifiedOssArtifact(authority);
  const bool versioned = !object.s3_version_id().empty() || oss;
  if (versioned && (storage_binding.empty() || storage_authority.empty() || !task_budget)) {
    throw std::invalid_argument("Versioned artifact read requires exact scoped storage authority");
  }
  const std::string_view tenant = task_budget ? std::string_view(task_budget->tenantId()) : std::string_view{};
  protocol::v2::ObjectStoreExecutionBinding storage;
  if (!storage_binding.empty() && (!storage.ParseFromString(storage_binding) ||
      (!tenant.empty() && storage.tenant_id() != tenant))) {
    throw std::invalid_argument("Artifact storage binding differs from the admitted task tenant");
  }
  if (oss) {
    if (object.size_bytes() > (64ULL << 20)) {
      throw std::invalid_argument("Qualified OSS artifact requires its exact bounded storage route");
    }
    resource::requireQualifiedArtifactRevision(authority, object);
    if (original_blob) {
      if (!original_blob->input || original_blob->input->SerializeAsString() != authority.SerializeAsString()
          || original_blob->role != protocol::v2::QualifiedLanceOssBlobWrite::STAGE_PRODUCER) {
        throw std::invalid_argument("Original Blob input cache differs from its exact elected receipt");
      }
      (void)resource::requireOriginalOssBlobRoute(*original_blob, object.opaque_uri(), storage, storage.tenant_id());
    } else {
      resource::requireQualifiedOssArtifactRoute(authority, object.opaque_uri(), storage, storage.tenant_id());
    }
  } else {
    if (original_blob) throw std::invalid_argument("Original OSS Blob cannot borrow an ordinary S3 cache owner");
    if (versioned && (!object.opaque_uri().starts_with("s3://") || object.s3_version_id() == "null" ||
        object.s3_version_id().size() > 1024)) {
      throw std::invalid_argument("Versioned artifact read requires exact scoped S3 storage authority");
    }
    if (object.has_exact_revision()) {
      resource::requireTypedArtifactRevision(authority, object);
    }
  }
  // Hold the actual task drain owner through local verification, waiting,
  // bounded backend reads, publication and failure cleanup. The nested range
  // operations alone charge payload bytes and count physical calls.
  auto materialization = task_budget
      ? std::make_optional(task_budget->begin(0, resource::TaskObjectReadBudget::Operation::METADATA))
      : std::nullopt;
  const auto key = artifactKey(tenant, storage_authority, object, versioned);
  const auto owner = key.substr(kDigestHexLength);
  std::shared_ptr<State::LoadState> load;
  MaterializedArtifact result;
  static_assert(std::is_nothrow_move_constructible_v<MaterializedArtifact>);
  {
    std::unique_lock<std::mutex> lock(state_->mutex);
    requireLive();
    auto& book = state_->book;
    if (state_->root.empty() || book.capacity() == 0) {
      throw std::runtime_error("Worker immutable artifact cache is disabled");
    }
    if (book.tenantLimit() < book.capacity() && tenant.empty()) {
      if (materialization) materialization->artifactRejected();
      throw std::invalid_argument("Tenant-limited artifact cache requires an admitted tenant");
    }
    auto loading = book.loads().find(key);
    if (loading != book.loads().end()) {
      load = loading->second;
      if (load->entry->size != object.size_bytes()) {
        throw std::invalid_argument("Artifact cache load differs from its declared size");
      }
      if (!waitForArtifactCacheCompletion(load->ready, lock,
              [&] { return load->complete; }, stopped)) {
        throw std::runtime_error("Artifact cache follower cancelled or expired");
      }
      if (load->failure) std::rethrow_exception(load->failure);
      MaterializedArtifact hit{load->entry->path, load->entry->size, 0};
      hit.lease_ = load->entry;
      if (materialization) materialization->artifactServed(hit.size_bytes, false);
      return hit;
    }

    auto hit = book.entries().find(key);
    if (hit != book.entries().end() && hit->second->verified) {
      const auto& entry = hit->second;
      if (entry->size != object.size_bytes()) {
        throw std::invalid_argument("Verified artifact cache entry differs from its declared size");
      }
      book.touch(entry);
      MaterializedArtifact cached{entry->path, entry->size, 0};
      cached.lease_ = entry;
      if (materialization) materialization->artifactServed(cached.size_bytes, false);
      return cached;
    }

    // A failed temporary-file retirement stays charged. Resolve it before
    // another load consumes any physical capacity; do not forget local bytes.
    if (state_->pending_local_cleanup) {
      for (const auto& [entry_key, entry] : book.entries()) {
        (void)entry_key;
        if (entry->pendingCleanup.empty()) continue;
        std::error_code error;
        std::filesystem::remove(entry->pendingCleanup, error);
        if (error) throw std::runtime_error("Artifact cache temporary cleanup remains unconfirmed");
        entry->pendingCleanup.clear();
      }
      state_->pending_local_cleanup = false;
    }
    std::shared_ptr<State::Entry> warm;
    if (hit != book.entries().end()) {
      const auto& entry = hit->second;
      if (entry->size == object.size_bytes()) {
        // Keep the warm physical bytes charged and pin its entry throughout
        // verification; no duplicate capacity reservation or premature LRU.
        warm = entry;
      } else {
        if (entry.use_count() != 1) throw std::runtime_error("Warm artifact cache entry is pinned");
        std::error_code error;
        std::filesystem::remove(entry->path, error);
        if (error) throw std::runtime_error("Cannot retire wrong-size warm artifact cache entry");
        book.retire(key);
      }
    }

    if (object.size_bytes() > book.tenantLimit()) {
      if (materialization) materialization->artifactRejected();
      throw std::runtime_error("Artifact object exceeds cache capacity");
    }
    // A definite cold miss with no read grant cannot fill a reservation.
    // Check before eviction. Warm verification and coalesced hits need no backend bytes.
    if (!warm) {
      const auto requested = task_budget ? task_budget->requestedBytes() : 0;
      const auto admitted = task_budget ? task_budget->admittedReadBytes() : remaining_object_store_read_bytes;
      if (object.size_bytes() > remaining_object_store_read_bytes || requested > admitted ||
          object.size_bytes() > admitted - requested) {
        if (materialization) materialization->artifactRejected();
        throw std::runtime_error("Artifact cache miss exceeds task object-store read grant");
      }
    }
    while (!warm && (!book.fits(object.size_bytes()) || !book.fitsTenant(owner, object.size_bytes()))) {
      // When a tenant is over its own ceiling, evicting another tenant
      // cannot admit this fill. Only global pressure may select a peer.
      const bool localOnly = !book.fitsTenant(owner, object.size_bytes());
      bool evicted = false;
      for (auto it = book.lru().rbegin(); it != book.lru().rend(); ++it) {
        const auto candidate = book.entries().find(*it);
        if (candidate == book.entries().end() || candidate->second.use_count() != 1) continue;
        const auto& victim = candidate->second;
        if (localOnly && victim->tenant != owner) continue;
        std::error_code error;
        std::filesystem::remove(victim->path, error);
        if (error) continue;  // Physical retirement is unconfirmed; keep its charge.
        book.retire(*it);
        if (materialization) materialization->artifactEvicted();
        evicted = true;
        break;
      }
      if (!evicted) {
        if (materialization) materialization->artifactRejected();
        throw std::runtime_error("Artifact cache capacity is exhausted by pinned or unreleased objects");
      }
    }

    auto entry = warm;
    if (!entry) {
      const auto path = (std::filesystem::path(state_->root) / key.substr(0, 2) / (key + ".bin")).string();
      entry = std::make_shared<State::Entry>(key, path, object.size_bytes(), owner);
    }
    // Every allocation needed for the successful result and index nodes
    // happens before the reservation is charged or storage I/O is attempted.
    result = MaterializedArtifact{entry->path, entry->size, 0};
    result.lease_ = entry;
    load = book.beginLoad(entry, static_cast<bool>(warm));
  }

  std::string pending_cleanup;
  std::exception_ptr failure;
  try {
    requireLive();
    const auto final_path = std::filesystem::path(load->entry->path);
    const auto directory = final_path.parent_path();
    std::filesystem::create_directories(directory);
    bool downloaded = false;
    bool valid_local_object = false;
    if (std::filesystem::exists(final_path)) {
      try {
        valid_local_object =
            inspectLocal(final_path, object.size_bytes(), scratch, requireLive) == expected_digest;
      } catch (const resource::FileContentError&) {
        valid_local_object = false;
      }
      // A stopped verification is not evidence of corrupt local content.
      requireLive();
      if (!valid_local_object) {
        std::filesystem::remove(final_path);
      }
    }
    if (!valid_local_object) {
      requireLive();
      if (object.size_bytes() > remaining_object_store_read_bytes) {
        throw std::runtime_error(
            "Artifact cache miss exceeds task object-store read grant");
      }
      const auto sequence = state_->temp_sequence.fetch_add(1);
      const auto temp_path = directory /
          (key + ".tmp." + std::to_string(::getpid()) + "." +
           std::to_string(sequence));
      struct TempGuard {
        std::filesystem::path path;
        std::string path_text;
        std::string& pending;
        ~TempGuard() {
          try {
            std::error_code error;
            std::filesystem::remove(path, error);
            if (error) pending = std::move(path_text);
          } catch (...) {
            pending = std::move(path_text);
          }
        }
      } temp_guard{temp_path, temp_path.string(), pending_cleanup};
      std::shared_ptr<facebook::velox::ReadFile> input;
      std::unique_ptr<resource::ScopedArtifactStorage> versioned_storage;
      std::optional<resource::ArtifactObjectRevision> original_revision;
      if (versioned) {
        const auto provider = resource::artifactObjectProviderForUri(object.opaque_uri());
        if (!provider) throw std::invalid_argument("Unknown versioned artifact provider");
        original_revision.emplace(*provider,
            object.opaque_uri(), object.has_exact_revision() ? object.exact_revision().version_id()
                : object.s3_version_id(), object.size_bytes(), expected_digest);
        versioned_storage = original_blob
            ? resource::openScopedOriginalOssBlobStorage(storage_binding, *original_blob, object.opaque_uri())
            : resource::openScopedArtifactStorage(*provider, storage_binding);
      } else {
        auto fs = facebook::velox::filesystems::getFileSystem(object.opaque_uri(), nullptr);
        if (!fs) throw std::runtime_error("No registered filesystem for artifact object");
        if (task_budget) input = resource::TaskBudgetReadFile::open(*fs, object.opaque_uri(), task_budget, {});
        else input = fs->openFileForRead(object.opaque_uri());
        if (input->size() != object.size_bytes()) {
          throw std::runtime_error("Remote artifact object size mismatch");
        }
      }
      requireLive();
      std::ofstream output(temp_path, std::ios::binary | std::ios::trunc);
      if (!output) {
        throw std::runtime_error(
            "Cannot create artifact cache temporary file: " + temp_path.string());
      }
      {
        OwnerVector<char> buffer(std::min<uint64_t>(kIoChunkBytes, object.size_bytes()), &scratch);
        const auto consume = [&](std::string_view bytes) {
          output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
          if (!output) throw std::runtime_error("Failed writing artifact cache object");
        };
        if (versioned) {
          versioned_storage->copyVersionedFile(*original_revision, buffer,
              *task_budget, consume, requireLive);
        } else {
          resource::copyExactFileRanges({expected_digest, object.size_bytes()}, buffer,
              [&](uint64_t offset, std::span<char> window) {
                return input->pread(offset, window.size(), window.data());
              }, consume, requireLive);
        }
      } // Release the copy window before a possible independent reopen.
      output.flush();
      if (!output) throw std::runtime_error("Failed flushing artifact cache object");
      output.close();
      if (!output) throw std::runtime_error("Failed closing artifact cache object");
      requireLive();
      std::error_code rename_error;
      std::filesystem::rename(temp_path, final_path, rename_error);
      if (rename_error) {
        if (!std::filesystem::exists(final_path) ||
            inspectLocal(final_path, object.size_bytes(), scratch, requireLive) != expected_digest) {
          throw std::runtime_error(
              "Failed to atomically publish artifact cache object: " +
              rename_error.message());
        }
      }
      downloaded = true;
    }
    if (!pending_cleanup.empty()) {
      throw std::runtime_error("Artifact cache temporary cleanup remains unconfirmed");
    }
    result.downloaded_bytes = downloaded ? result.size_bytes : 0;
    std::lock_guard<std::mutex> lock(state_->mutex);
    // The last live checkpoint is the publication linearization point; the
    // cache lock keeps the result invisible until the verified load commits.
    requireLive();
    state_->book.publish(load);
    if (materialization) materialization->artifactServed(result.size_bytes, downloaded);
    return result;
  } catch (...) {
    failure = std::current_exception();
  }

  // If publication has not completed, a real local file may nonetheless
  // remain. Prove absence before releasing a newly reserved physical charge.
  bool keep_local = true;
  try {
    std::error_code error;
    const bool exists = std::filesystem::exists(load->entry->path, error);
    keep_local = exists || static_cast<bool>(error);
  } catch (...) {
    // Unknown local disposition remains accounted and unverified.
  }
  {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (!pending_cleanup.empty()) {
      load->entry->pendingCleanup = std::move(pending_cleanup);
      state_->pending_local_cleanup = true;
      keep_local = true;
    }
    state_->book.fail(load, failure, keep_local);
  }
  std::rethrow_exception(failure);
}

}  // namespace pangrova::resource
