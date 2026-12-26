// Production physical cache bookkeeping with actual standard allocator failure
// and logical byte counters. No cloud, protobuf, or Velox dependency.
#include "engine/resource/artifact/cache/ArtifactCacheBookkeeping.h"

#include <iostream>
#include <limits>
#include <new>
#include <stdexcept>

using pangrova::resource::ArtifactCacheBookkeeping;
namespace {
void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

class FailingMetadata final : public std::pmr::memory_resource {
 public:
  void arm(size_t accepted) { armed_ = true; remaining_ = accepted; }
  void disarm() noexcept { armed_ = false; }
  size_t attempts() const noexcept { return attempts_; }

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    ++attempts_;
    if (armed_ && remaining_ == 0) throw std::bad_alloc();
    if (armed_) --remaining_;
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
    std::pmr::new_delete_resource()->deallocate(pointer, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }
  bool armed_ = false;
  size_t remaining_ = 0;
  size_t attempts_ = 0;
};

auto entry(std::string key, uint64_t bytes, std::string tenant = "one") {
  auto path = "/fixture/" + key;
  return std::make_shared<ArtifactCacheBookkeeping::Entry>(std::move(key), std::move(path),
      bytes, std::move(tenant));
}

auto failure() { return std::make_exception_ptr(std::runtime_error("ordinary cache load failed")); }

template <typename Call>
bool logicRejected(Call&& call) {
  try {
    call();
    return false;
  } catch (const std::logic_error&) {
    return true;
  }
}

void empty(const ArtifactCacheBookkeeping& book) {
  require(book.fitsTenant("one", book.tenantLimit()), "Cache registration leaked tenant credit");
  require(book.used() == 0 && book.reserved() == 0 && book.entries().empty() &&
      book.loads().empty() && book.lru().empty(), "Cache metadata failure leaked an owner or charge");
}

void ordinaryRegistrationFailures() {
  unsigned rejected = 0;
  for (size_t allocation = 0; allocation < 32; ++allocation) {
    FailingMetadata memory;
    ArtifactCacheBookkeeping book(&memory);
    book.reset(16);
    auto item = entry("object", 7);
    memory.arm(allocation);
    ArtifactCacheBookkeeping::LoadPtr load;
    try {
      load = book.beginLoad(item, false);
    } catch (const std::bad_alloc&) {
      ++rejected;
    }
    memory.disarm();
    if (!load) {
      empty(book);
      // A failed metadata registration must not poison the next real owner.
      load = book.beginLoad(item, false);
      book.fail(load, failure(), false);
      empty(book);
      continue;
    }
    require(book.used() == 0 && book.reserved() == 7 && book.entries().size() == 1 &&
        book.loads().size() == 1 && book.lru().size() == 1, "New load registration is not exact");
    const auto before = memory.attempts();
    memory.arm(0);
    book.publish(load);
    require(memory.attempts() == before, "Successful cache publication attempted metadata allocation");
    memory.disarm();
    require(book.used() == 7 && book.reserved() == 0 && book.loads().empty() &&
        item->verified && load->complete && !load->failure, "Cache publication did not commit one owner");
    require(logicRejected([&] { book.reset(0); }), "Shutdown released a pinned cache owner");
    load.reset();
    item.reset();
    book.retire("object");
    empty(book);
    require(rejected >= 4, "Did not exercise all independent registration allocations");
    std::cout << "PASS actual new-load metadata allocation failures=" << rejected
              << ", zero allocating publication\n";
    return;
  }
  throw std::runtime_error("No successful normal cache registration");
}

void ordinaryWarmRegistrationFailures() {
  unsigned rejected = 0;
  for (size_t allocation = 0; allocation < 32; ++allocation) {
    FailingMetadata memory;
    ArtifactCacheBookkeeping book(&memory);
    book.reset(9);
    auto item = entry("warm", 9);
    memory.arm(allocation);
    bool success = false;
    try {
      book.addWarm(item);
      success = true;
    } catch (const std::bad_alloc&) {
      ++rejected;
    }
    memory.disarm();
    if (!success) {
      empty(book);
      continue;
    }
    require(book.used() == 9 && !book.fits(1), "Warm resident capacity differs");
    memory.arm(0);
    bool failed = false;
    try {
      (void)book.beginLoad(item, true);
    } catch (const std::bad_alloc&) {
      failed = true;
    }
    memory.disarm();
    require(failed && book.used() == 9 && book.reserved() == 0 &&
        book.entries().at("warm") == item && book.loads().empty(),
        "Warm metadata failure lost its actual resident charge");
    auto load = book.beginLoad(item, true);
    require(book.reserved() == 0 && book.used() == 9 && !book.fits(1),
        "Warm verification reserved the same physical bytes twice");
    book.fail(load, failure(), true);
    require(book.used() == 9 && !item->verified && load->complete && load->failure,
        "Uncertain warm failure retired physical bytes");
    load = book.beginLoad(item, true);
    book.fail(load, failure(), false);
    empty(book);
    require(rejected >= 2, "Did not exercise warm table/list allocation faults");
    std::cout << "PASS warm metadata allocation failures=" << rejected
              << ", retained present/unconfirmed and released proven absent\n";
    return;
  }
  throw std::runtime_error("No successful warm registration");
}

void retainedAndRetry() {
  FailingMetadata memory;
  ArtifactCacheBookkeeping book(&memory);
  book.reset(8);
  auto item = entry("pending", 8);
  auto load = book.beginLoad(item, false);
  const auto observed = book.loads().at("pending");
  require(observed == load, "Coalesced lookup selected a different owner");
  bool rejected = false;
  try {
    (void)book.beginLoad(item, false);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  require(rejected, "Second concurrent load was admitted for the same key");
  require(logicRejected([&] { book.reset(0); }), "Active cache load did not retain directory ownership");
  item->pendingCleanup = "/fixture/pending.tmp";
  const auto before = memory.attempts();
  memory.arm(0);
  book.fail(load, failure(), false);
  require(memory.attempts() == before, "Failure cleanup attempted metadata allocation");
  memory.disarm();
  require(book.used() == 8 && book.reserved() == 0 && !item->verified &&
      load->complete && observed->failure && book.loads().empty(),
      "Unconfirmed temporary physical object lost its reservation");
  require(logicRejected([&] { book.publish(load); }), "Completed failed load was published twice");
  // The local cache has now confirmed its own temporary-file cleanup.
  item->pendingCleanup.clear();
  auto retry = book.beginLoad(item, true);
  require(book.used() == 8 && book.reserved() == 0, "Retry double-charged retained physical object");
  book.publish(retry);
  require(retry->complete && item->verified && book.used() == 8, "Retained retry did not converge");
  require(logicRejected([&] { book.retire("pending"); }), "Pinned successful object was retired");
}

void tenantReservations() {
  ArtifactCacheBookkeeping book;
  book.reset(128, 64);
  auto first = book.beginLoad(entry("a", 60), false);
  require(!book.fitsTenant("one", 5) && book.fitsTenant("two", 64), "Pending fill escaped tenant quota");
  require(logicRejected([&] { book.beginLoad(entry("b", 10), false); }), "Overlapping fill exceeded quota");
  auto other = book.beginLoad(entry("c", 64, "two"), false);
  book.fail(first, failure(), true);
  require(!book.fitsTenant("one", 5), "Unconfirmed cleanup released tenant credit");
  book.fail(other, failure(), false);
  require(book.fitsTenant("two", 64), "Failed cold fill leaked tenant bytes");
  auto retry = book.beginLoad(first->entry, true);
  book.publish(retry);
  require(book.fitsTenant("one", 4) && !book.fitsTenant("one", 5), "Warm fill was charged twice");
  first.reset();
  retry.reset();
  book.retire("a");
  empty(book);
}

void overflowSafeCapacity() {
  ArtifactCacheBookkeeping book;
  const auto maximum = std::numeric_limits<uint64_t>::max();
  book.reset(maximum);
  auto first = entry("resident", maximum - 8);
  book.addWarm(first);
  first.reset();
  auto next = entry("new", 8);
  auto load = book.beginLoad(next, false);
  require(book.used() == maximum - 8 && book.reserved() == 8 && !book.fits(1) &&
      !book.fits(maximum), "Physical cache capacity overflow admitted excess bytes");
  book.publish(load);
  require(book.used() == maximum && book.reserved() == 0 && !book.fits(1),
      "Full capacity publication overflowed accounting");
  load.reset();
  next.reset();
  book.retire("new");
  require(book.used() == maximum - 8 && book.fits(8) && !book.fits(9),
      "Exact retirement did not restore its bounded credit");
  book.retire("resident");
  empty(book);
}
}  // namespace

int main() {
  try {
    ordinaryRegistrationFailures();
    ordinaryWarmRegistrationFailures();
    retainedAndRetry();
    tenantReservations();
    overflowSafeCapacity();
    std::cout << "PASS physical cache reservation/publish/failure, owner pin and UINT64 capacity\n";
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
