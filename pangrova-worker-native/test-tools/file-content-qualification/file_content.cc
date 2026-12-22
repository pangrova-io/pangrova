// Real bounded local file and OpenSSL identity component; no provider SDK.
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/PreparedArtifactPayload.h"
#include "engine/resource/ScopedArtifactStorage.h"
#include "engine/resource/TaskBudgetFileRanges.h"
#include "engine/resource/local/LocalArtifactPublication.h"

#include <array>
#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <optional>
#include <sstream>
#include <streambuf>
#include <thread>
#include <vector>

#include <sys/resource.h>

using namespace pangrova::resource;
namespace {
void require(bool result, const char* reason) {
  if (!result) throw std::runtime_error(reason);
}

template <typename Call>
bool contentRejected(Call&& call) {
  try {
    call();
    return false;
  } catch (const FileContentError&) {
    return true;
  }
}

std::string hex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : bytes) {
    result.push_back(digits[byte >> 4]);
    result.push_back(digits[byte & 15]);
  }
  return result;
}

void write(const std::filesystem::path& path, std::string_view bytes,
    std::ios::openmode mode = std::ios::trunc) {
  std::ofstream output(path, std::ios::binary | mode);
  output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  output.close();
  require(static_cast<bool>(output), "Cannot write real local fixture");
}

void exactLocalPayload() {
  std::array<char, 4> destination{};
  std::istringstream good("abcd");
  readExactFileBytes(good, destination);
  require(std::string_view(destination.data(), destination.size()) == "abcd", "Exact payload differs");
  std::istringstream longer("abcde");
  require(contentRejected([&] { readExactFileBytes(longer, destination); }),
      "Longer source accepted as exact payload");
  std::istringstream shorter("abc");
  require(contentRejected([&] { readExactFileBytes(shorter, destination); }),
      "Shorter source accepted as exact payload");

  std::istringstream throwingClean("abcd");
  throwingClean.exceptions(std::ios::eofbit | std::ios::failbit | std::ios::badbit);
  readExactFileBytes(throwingClean, destination);
  std::istringstream inspectedClean("abc");
  inspectedClean.exceptions(std::ios::eofbit | std::ios::failbit | std::ios::badbit);
  require(inspectFileContent(inspectedClean, destination).size == 3,
      "Clean EOF with caller stream exceptions lost exact identity");

  FileContentDigest backend;
  require(contentRejected([&] { backend.appendExact("abc", 4); }),
      "Short remote returned range accepted into identity");
  backend.appendExact("abcd", 4);
  const auto identity = backend.finish();
  require(identity.size == 4 && hex(identity.sha256) ==
      "88d4266fd4e6338d13b845fcf289579d209c897823b9217da3e161936f031589",
      "Returned byte count/digest proof differs");
}

// A normal read or EOF-probe I/O failure is distinct from a completed file.
class ReadFault final : public std::streambuf {
 public:
  explicit ReadFault(bool failAtEof) : failAtEof_(failAtEof) {}

 protected:
  std::streamsize xsgetn(char* dst, std::streamsize count) override {
    if (read_) throw std::ios_base::failure("ordinary fixture disk read failed");
    read_ = true;
    std::fill_n(dst, count, 'a');
    return count;
  }
  int_type underflow() override {
    if (failAtEof_) throw std::ios_base::failure("ordinary fixture EOF read failed");
    return traits_type::eof();
  }

 private:
  bool read_ = false;
  bool failAtEof_;
};

void ordinaryReadFailures() {
  std::array<char, 4> scratch{};
  ReadFault fault(false);
  std::istream inspection(&fault);
  require(contentRejected([&] { (void)inspectFileContent(inspection, scratch); }),
      "I/O failure became a completed prefix identity");
  ReadFault throwingFault(false);
  std::istream throwingInspection(&throwingFault);
  throwingInspection.exceptions(std::ios::badbit);
  require(contentRejected([&] { (void)inspectFileContent(throwingInspection, scratch); }),
      "Throwing I/O source failure lost its content failure classification");
  ReadFault eofFault(true);
  std::istream payload(&eofFault);
  require(contentRejected([&] { readExactFileBytes(payload, scratch); }),
      "Failed EOF probe was accepted as a clean exact payload");

  std::istringstream good("aaaaaaaa");
  const auto identity = inspectFileContent(good, scratch);
  ReadFault copyFault(false);
  std::istream copy(&copyFault);
  uint64_t emitted = 0;
  require(contentRejected([&] {
    copyExactFileContent(copy, identity, scratch, [&](std::string_view chunk) { emitted += chunk.size(); });
  }) && emitted == 4, "A failed second chunk became successful or emitted unconfirmed bytes");
}

void changedRealFile(const std::filesystem::path& path) {
  std::array<char, 2> scratch{};
  for (std::string_view changed : {"uvwxyz", "abcdefg", "abc"}) {
    write(path, "abcdef");
    std::ifstream source(path, std::ios::binary);
    const auto identity = inspectFileContent(source, scratch);
    require(identity.size == 6, "Incorrect real source inspection");
    write(path, changed);
    rewindFileContent(source);
    uint64_t emitted = 0;
    require(contentRejected([&] {
      copyExactFileContent(source, identity, scratch, [&](std::string_view chunk) { emitted += chunk.size(); });
    }), "Changed real file returned original identity");
    require(emitted <= identity.size, "Changed file exceeded its already inspected write window");
  }
}

void originalOpenedFileSurvivesOrdinaryRotation(const std::filesystem::path& path) {
  std::array<char, 3> scratch{};
  write(path, "original");
  std::ifstream source(path, std::ios::binary);
  const auto identity = inspectFileContent(source, scratch);
  std::filesystem::rename(path, path.string() + ".previous");
  write(path, "new-file");
  rewindFileContent(source);
  std::string emitted;
  copyExactFileContent(source, identity, scratch, [&](std::string_view chunk) { emitted.append(chunk); });
  require(emitted == "original", "Second pass reopened a changed file name");
}

class ReadStopped final : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

std::string_view localRange(std::ifstream& source, uint64_t offset, std::span<char> window) {
  source.seekg(static_cast<std::streamoff>(offset));
  source.read(window.data(), static_cast<std::streamsize>(window.size()));
  require(source.gcount() >= 0, "Cannot obtain actual local range length");
  return {window.data(), static_cast<size_t>(source.gcount())};
}

void boundedRangeMaterialization(const std::filesystem::path& path,
    const FileContentIdentity& identity, std::span<char> scratch) {
  std::ifstream source(path, std::ios::binary);
  auto budget = std::make_shared<TaskObjectReadBudget>(identity.size);
  FileContentDigest consumed;
  {
    auto materialization = budget->begin(0, TaskObjectReadBudget::Operation::METADATA);
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      auto attempt = budget->begin(window.size());
      attempt.startCall();
      const auto bytes = localRange(source, offset, window);
      attempt.completeCall(bytes.size());
      return bytes;
    }, [&](std::string_view bytes) {
      require(budget->activeReads() == 1, "Local output lost its original task drain owner");
      consumed.append(bytes);
    }, [&] {
      if (budget->stopped()) throw ReadStopped("Current task stopped");
    });
  }
  const auto counts = budget->snapshot();
  require(consumed.finish() == identity && budget->activeReads() == 0
      && counts.requested_bytes == identity.size && counts.returned_bytes == identity.size
      && counts.payload_calls == identity.size / scratch.size()
      && counts.metadata_calls == 0, "Bounded range copy charged or copied bytes incorrectly");

  rewindFileContent(source);
  auto cancelling = std::make_shared<TaskObjectReadBudget>(identity.size);
  auto owner = std::make_optional(cancelling->begin(0, TaskObjectReadBudget::Operation::METADATA));
  std::atomic_bool drained{false};
  std::thread drain;
  bool drainEntered = false;
  bool rejected = false;
  uint64_t calls = 0;
  uint64_t emitted = 0;
  std::exception_ptr unexpected;
  try {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      auto attempt = cancelling->begin(window.size());
      attempt.startCall();
      const auto bytes = localRange(source, offset, window);
      attempt.completeCall(bytes.size());
      if (++calls == 1) {
        drain = std::thread([&] {
          cancelling->stopAndDrain();
          drained = true;
        });
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!cancelling->stopped() && std::chrono::steady_clock::now() < until) {
          std::this_thread::yield();
        }
        drainEntered = cancelling->stopped();
        if (!drainEntered) cancelling->requestCancel();
      }
      return bytes;
    }, [&](std::string_view bytes) { emitted += bytes.size(); }, [&] {
      if (cancelling->stopped()) throw ReadStopped("Stopped joined local range");
    });
  } catch (const ReadStopped&) {
    rejected = true;
  } catch (...) {
    unexpected = std::current_exception();
  }
  const bool retained = cancelling->activeReads() == 1 && !drained.load();
  owner.reset();
  if (drain.joinable()) drain.join();
  if (unexpected) std::rethrow_exception(unexpected);
  const auto stopped = cancelling->snapshot();
  require(drainEntered && retained && drained && rejected && calls == 1 && emitted == 0
      && stopped.requested_bytes == scratch.size() && stopped.returned_bytes == scratch.size()
      && stopped.payload_calls == 1 && stopped.metadata_calls == 0,
      "Cancellation admitted more ranges, emitted unowned bytes, or drained before its local owner");

  rewindFileContent(source);
  bool inspectionStopped = false;
  try {
    (void)inspectFileContent(source, scratch, [&] {
      if (source.tellg() >= static_cast<std::streamoff>(scratch.size())) {
        throw ReadStopped("Cancelled warm verification");
      }
    });
  } catch (const ReadStopped&) {
    inspectionStopped = true;
  }
  rewindFileContent(source);
  require(inspectionStopped && inspectFileContent(source, scratch) == identity,
      "A stopped warm verification became corrupt content");
  std::cout << "PASS exact local range stream, single payload admission, joined cancellation and warm owner\n";
}

void finalRangePublicationCheckpoint(const std::filesystem::path& path) {
  write(path, "ordinary");
  std::ifstream source(path, std::ios::binary);
  std::array<char, 4> scratch{};
  const auto identity = inspectFileContent(source, scratch);
  rewindFileContent(source);
  bool stopped = false;
  bool rejected = false;
  uint64_t copied = 0;
  try {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      return localRange(source, offset, window);
    }, [&](std::string_view bytes) {
      copied += bytes.size();
      stopped = copied == identity.size;
    }, [&] {
      if (stopped) throw ReadStopped("Stopped before successful range publication");
    });
  } catch (const ReadStopped&) {
    rejected = true;
  }
  require(rejected && copied == identity.size, "Last consumed range ignored its final task checkpoint");

  rewindFileContent(source);
  uint64_t reads = 0;
  rejected = false;
  try {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      ++reads;
      return localRange(source, offset, window);
    }, [](std::string_view) {}, [] { throw ReadStopped("Stopped before the first read"); });
  } catch (const ReadStopped&) {
    rejected = true;
  }
  require(rejected && reads == 0, "Stopped task entered its first local range");

  // An ordinary short/truncated source cannot complete the previously selected
  // identity even when its first range is still present.
  write(path, "ord");
  std::ifstream shortSource(path, std::ios::binary);
  require(contentRejected([&] {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      return localRange(shortSource, offset, window);
    }, [](std::string_view) {}, [] {});
  }), "Short local range completed its old identity");
  write(path, "constant");
  std::ifstream changedSource(path, std::ios::binary);
  require(contentRejected([&] {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      return localRange(changedSource, offset, window);
    }, [](std::string_view) {}, [] {});
  }), "Changed same-length local ranges completed their old identity");
  std::cout << "PASS first/last-range cancellation and ordinary truncated/changed exact source\n";
}

void wholeFileVerification(const std::filesystem::path& path) {
  constexpr size_t windowBytes = 64 * 1024;
  const std::string contents(2 * windowBytes + 17, 'q');
  write(path, contents);
  std::ifstream source(path, std::ios::binary);
  std::array<char, windowBytes> scratch{};
  const auto identity = inspectFileContent(source, scratch);

  // Genuine former per-window admission: a remaining grant that admits the
  // first window but not the whole file performs an unnecessary prefix read.
  rewindFileContent(source);
  auto previous = std::make_shared<TaskObjectReadBudget>(windowBytes + 1);
  bool oldDenied = false;
  try {
    copyExactFileRanges(identity, scratch, [&](uint64_t offset, std::span<char> window) {
      auto attempt = previous->beginCall(window.size());
      const auto bytes = localRange(source, offset, window);
      attempt.completeCall(bytes.size());
      return bytes;
    }, [](std::string_view) {}, [] {});
  } catch (const ObjectReadRejected& failure) {
    oldDenied = failure.reason() == ObjectReadRejected::Reason::EXHAUSTED;
  }
  const auto prefix = previous->snapshot();
  require(oldDenied && prefix.requested_bytes == windowBytes && prefix.returned_bytes == windowBytes
      && prefix.payload_calls == 1 && previous->activeReads() == 0,
      "Former local range verification no longer matches its actual prefix accounting");

  // Same production range helper, one prospective owner as TaskBudgetReadFile.
  // read and checkpoint callbacks hold actual range evidence, not a mock provider.
  const auto verify = [&](std::ifstream& input, const std::shared_ptr<TaskObjectReadBudget>& budget,
                          bool stopAfterFirst, uint64_t& calls) {
    bool preflight = true;
    copyAdmittedFileRanges(identity, scratch, *budget, [&](uint64_t offset, std::span<char> window) {
      require(budget->activeReads() == 1 && budget->requestedBytes() == identity.size,
          "Whole verification lost or duplicated its prospective reservation");
      const auto bytes = localRange(input, offset, window);
      ++calls;
      if (stopAfterFirst && calls == 1) budget->requestCancel();
      return bytes;
    }, [](std::string_view) {}, [&] {
      if (preflight) {
        preflight = false;
        require(budget->activeReads() == 0, "Whole verification claimed a reservation before preflight");
      } else {
        require(budget->activeReads() == 1, "Whole digest lost its owner before completion");
      }
      if (budget->stopped()) throw ReadStopped("Whole verification cancelled");
    });
  };

  rewindFileContent(source);
  auto denied = std::make_shared<TaskObjectReadBudget>(windowBytes + 1);
  uint64_t calls = 0;
  bool refused = false;
  try { verify(source, denied, false, calls); }
  catch (const ObjectReadRejected& failure) {
    refused = failure.reason() == ObjectReadRejected::Reason::EXHAUSTED;
  }
  const auto insufficient = denied->snapshot();
  require(refused && calls == 0 && insufficient.requested_bytes == 0 && insufficient.returned_bytes == 0
      && insufficient.payload_calls == 0 && denied->activeReads() == 0
      && source.tellg() == std::streampos(0), "Insufficient whole grant entered a local window");

  auto admitted = std::make_shared<TaskObjectReadBudget>(identity.size + 4);
  verify(source, admitted, false, calls);
  const auto verified = admitted->snapshot();
  require(calls == 3 && verified.requested_bytes == identity.size && verified.returned_bytes == identity.size
      && verified.payload_calls == 3 && verified.failed_calls == 0 && admitted->activeReads() == 0,
      "Complete whole verification lost or duplicated actual joined ranges");
  {
    auto next = admitted->beginCall(4);
    const auto bytes = localRange(source, 0, std::span<char>(scratch.data(), 4));
    require(bytes == "qqqq", "Subsequent actual local scan differs");
    next.completeCall(bytes.size());
  }
  require(admitted->requestedBytes() == identity.size + 4
      && admitted->completedReturnedBytes() == identity.size + 4 && admitted->snapshot().payload_calls == 4,
      "Verification double charged the subsequent admitted scan");

  rewindFileContent(source);
  auto stopped = std::make_shared<TaskObjectReadBudget>(identity.size);
  calls = 0;
  bool cancelled = false;
  try { verify(source, stopped, true, calls); }
  catch (const ReadStopped&) { cancelled = true; }
  const auto cancellation = stopped->snapshot();
  require(cancelled && calls == 1 && cancellation.requested_bytes == identity.size
      && cancellation.returned_bytes == windowBytes && cancellation.payload_calls == 1
      && cancellation.failed_calls == 0 && stopped->activeReads() == 0,
      "Cancelled verification refunded admitted bytes or started another window");

  source.close();
  write(path, std::string_view(contents.data(), windowBytes + 7));
  std::ifstream truncated(path, std::ios::binary);
  auto partial = std::make_shared<TaskObjectReadBudget>(identity.size);
  calls = 0;
  require(contentRejected([&] { verify(truncated, partial, false, calls); }),
      "Truncated whole verification accepted its original digest");
  const auto shortRead = partial->snapshot();
  bool noRefund = false;
  try { (void)partial->beginCall(1); }
  catch (const ObjectReadRejected& failure) {
    noRefund = failure.reason() == ObjectReadRejected::Reason::EXHAUSTED;
  }
  require(noRefund && calls == 2 && shortRead.requested_bytes == identity.size
      && shortRead.returned_bytes == windowBytes + 7 && shortRead.payload_calls == 2
      && shortRead.failed_calls == 0 && partial->activeReads() == 0,
      "A genuine short returned range changed its accounting or refunded the original grant");
  truncated.close();
  write(path, std::string(contents.size(), 'r'));
  std::ifstream changed(path, std::ios::binary);
  auto changedBudget = std::make_shared<TaskObjectReadBudget>(identity.size);
  calls = 0;
  require(contentRejected([&] { verify(changed, changedBudget, false, calls); }),
      "Changed same-length whole verification accepted its original digest");
  const auto changedRead = changedBudget->snapshot();
  require(calls == 3 && changedRead.requested_bytes == identity.size && changedRead.returned_bytes == identity.size
      && changedRead.payload_calls == 3 && changedRead.failed_calls == 0 && changedBudget->activeReads() == 0,
      "Content mismatch changed actual whole-file read accounting");
  std::cout << "PASS real 128 KiB + 17 verification: refused grant former prefix=65536 bytes, "
               "whole admission=0; complete/cancelled/short/changed outcomes retain exact original ownership\n";
}

// Exercises the production scoped storage copy against a physical local file,
// without pretending to qualify a remote SDK. The ranges, scratch and output
// use actual disk I/O; only the provider-specific source is replaced.
class DiskArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit DiskArtifactStorage(const std::filesystem::path& source)
      : input_(source, std::ios::binary) {
    require(static_cast<bool>(input_), "Cannot open actual native artifact fixture");
  }

  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }
  uint64_t calls() const noexcept { return calls_; }
  uint64_t bytes() const noexcept { return bytes_; }
  uint64_t opens() const noexcept { return opens_; }
  uint64_t activeReaders() const noexcept { return activeReaders_; }

 private:
  class Reader final : public ScopedObjectVersionReader {
   public:
    explicit Reader(DiskArtifactStorage& owner) : owner_(owner) {
      ++owner_.activeReaders_;
    }
    ~Reader() override { --owner_.activeReaders_; }
    void readRange(uint64_t offset, uint64_t count, char* destination,
        const ScopedRangeReadContext&) const override {
      const auto returned = localRange(owner_.input_, offset, {destination, static_cast<size_t>(count)});
      require(returned.size() == count, "Actual local artifact range differs from requested count");
      ++owner_.calls_;
      owner_.bytes_ += count;
    }
   private:
    DiskArtifactStorage& owner_;
  };

  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(const ArtifactObjectRevision& original) override {
    require(original.version() == "disk-fixture-v1", "Native artifact changed its original fixture version");
    ++opens_;
    return std::make_unique<Reader>(*this);
  }

  ArtifactObjectRevision putPreparedVersion(std::istream&, const ArtifactObjectDraft&,
      facebook::velox::memory::MemoryPool*, const std::function<void()>&) override {
    throw std::logic_error("Local read-only component fixture does not publish remote objects");
  }

  std::ifstream input_;
  uint64_t calls_ = 0;
  uint64_t bytes_ = 0;
  uint64_t opens_ = 0;
  uint64_t activeReaders_ = 0;
};

void scopedArtifactMaterialization(const std::filesystem::path& path,
    const FileContentIdentity& identity, std::span<char> scratch) {
  DiskArtifactStorage storage(path);
  const ArtifactObjectRevision original(storage.provider(), "oss://fixture-bucket/original/artifact.bin",
      "disk-fixture-v1", identity.size, identity.sha256);
  auto budget = std::make_shared<TaskObjectReadBudget>(identity.size);
  const auto restored = path.string() + ".restored";
  {
    std::ofstream output(restored, std::ios::binary);
    require(static_cast<bool>(output), "Cannot open private Native artifact output");
    storage.copyVersionedFile(original, scratch, *budget, [&](std::string_view chunk) {
      require(budget->activeReads() == 1 && budget->requestedBytes() == identity.size
          && storage.activeReaders() == 1 && chunk.size() <= scratch.size(),
          "Native artifact lost its original reader, whole-file owner or bounded window");
      output.write(chunk.data(), static_cast<std::streamsize>(chunk.size()));
      require(static_cast<bool>(output), "Native private artifact write failed");
    }, [] {});
    output.flush();
    require(static_cast<bool>(output), "Native private artifact flush failed");
  }
  const auto count = budget->snapshot();
  require(storage.opens() == 1 && storage.activeReaders() == 0
      && storage.bytes() == identity.size && count.requested_bytes == identity.size
      && count.returned_bytes == identity.size && count.payload_calls == storage.calls()
      && count.failed_calls == 0 && budget->activeReads() == 0,
      "Native scoped materialization did not account for its real joined reads");
  std::ifstream observed(restored, std::ios::binary);
  require(inspectFileContent(observed, scratch) == identity, "Native private artifact differs from the real input");
  std::cout << "PASS scoped Native artifact one retained reader through " << storage.calls()
            << " bounded disk ranges, whole-file reservation and private output" << '\n';
}

void boundedLargeFile(const std::filesystem::path& path) {
  constexpr size_t chunkBytes = 64 * 1024;
  constexpr uint64_t chunks = 1536;  // 96 MiB of actual local file bytes.
  std::array<char, chunkBytes> fixture{};
  for (size_t i = 0; i < fixture.size(); ++i) fixture[i] = static_cast<char>(i % 251);
  {
    std::ofstream output(path, std::ios::binary);
    for (uint64_t i = 0; i < chunks; ++i) output.write(fixture.data(), fixture.size());
    output.close();
    require(static_cast<bool>(output), "Cannot create bounded real large-file fixture");
  }
  std::ifstream source(path, std::ios::binary);
  std::array<char, chunkBytes> scratch{};
  const auto identity = inspectFileContent(source, scratch);
  require(identity.size == chunks * chunkBytes && hex(identity.sha256) ==
      "735f41c5fe8dc25aea3d73a9a9c43ad9540cf0b0774c02967def4a4245ae56e9",
      "96 MiB source differs from independent SHA-256 golden");
  rewindFileContent(source);
  FileContentDigest consumed;
  uint64_t calls = 0;
  uint64_t checks = 0;
  copyExactFileContent(source, identity, scratch, [&](std::string_view chunk) {
    require(chunk.size() <= scratch.size(), "Copy exceeded borrowed scratch");
    require(checks == 2 * (calls + 1), "Consumer did not receive a live joined window");
    consumed.append(chunk);
    ++calls;
  }, [&] { ++checks; });
  require(calls == chunks && checks == 2 * chunks + 2 && consumed.finish() == identity,
      "Bounded large-file copy differs");

  // Stop an ordinary long transfer before the fourth window. Neither the
  // physical source nor caller-owned sink is allowed to advance further.
  struct StoppedTransfer {};
  rewindFileContent(source);
  calls = 0;
  checks = 0;
  bool stopped = false;
  try {
    copyExactFileContent(source, identity, scratch, [&](std::string_view chunk) {
      require(chunk.size() == scratch.size(), "Unexpected normal transfer window");
      ++calls;
    }, [&] {
      if (++checks == 7) throw StoppedTransfer{};
    });
  } catch (const StoppedTransfer&) {
    stopped = true;
  }
  require(stopped && calls == 3 && source.tellg() == static_cast<std::streamoff>(3 * chunkBytes),
      "Stopped ordinary transfer read or consumed beyond its last joined window");
  std::cout << "PASS sequential artifact copy 3074 live checks, ordinary stop after three joined windows" << '\n';
  boundedRangeMaterialization(path, identity, scratch);
  scopedArtifactMaterialization(path, identity, scratch);
  struct rusage usage{};
  require(getrusage(RUSAGE_SELF, &usage) == 0, "Cannot measure qualification RSS");
  std::cout << "PASS 96 MiB actual local file, 64 KiB scratch, SHA-256=" << hex(identity.sha256)
            << ", peak RSS KiB=" << usage.ru_maxrss << '\n';
}
struct PayloadEvidence {
  uint64_t live = 0;
  unsigned allocations = 0;
  unsigned releases = 0;
  bool retired = false;
  void* pointer = nullptr;
};

class PayloadPool final {
 public:
  PayloadPool(std::shared_ptr<PayloadEvidence> evidence, uint64_t limit)
      : evidence_(std::move(evidence)), limit_(limit) {}
  ~PayloadPool() {
    if (evidence_->live) std::terminate();
    evidence_->retired = true;
  }
  void* allocate(int64_t bytes) {
    if (bytes <= 0 || static_cast<uint64_t>(bytes) > limit_ || evidence_->live) throw std::bad_alloc();
    auto* pointer = ::operator new(static_cast<size_t>(bytes));
    evidence_->pointer = pointer;
    evidence_->live = static_cast<uint64_t>(bytes);
    ++evidence_->allocations;
    return pointer;
  }
  void free(void* pointer, int64_t bytes) {
    if (pointer != evidence_->pointer || static_cast<uint64_t>(bytes) != evidence_->live) std::terminate();
    ::operator delete(pointer);
    evidence_->pointer = nullptr;
    evidence_->live = 0;
    ++evidence_->releases;
  }
 private:
  std::shared_ptr<PayloadEvidence> evidence_;
  uint64_t limit_;
};

void sequentialPreparedParts(const std::filesystem::path& path) {
  constexpr uint64_t partBytes = 8 * 1024 * 1024 - 17;
  std::array<char, 64 * 1024> scratch{};
  std::ifstream source(path, std::ios::binary);
  const auto expected = inspectFileContent(source, scratch);
  require(expected.size == 96 * 1024 * 1024 && hex(expected.sha256) ==
      "735f41c5fe8dc25aea3d73a9a9c43ad9540cf0b0774c02967def4a4245ae56e9",
      "Actual stream fixture differs from independent original SHA-256");
  rewindFileContent(source);
  auto evidence = std::make_shared<PayloadEvidence>();
  auto pool = std::make_shared<PayloadPool>(evidence, partBytes);
  const auto destination = path.string() + ".parts";
  {
    RetainedPoolBuffer<PayloadPool> part(pool, partBytes);
    ExactFilePayloadReader reader(source, expected);
    std::ofstream output(destination, std::ios::binary);
    uint64_t parts = 0;
    uint64_t bytes = 0;
    while (reader.remaining() != 0) {
      auto window = reader.readNext({part.data(), part.size()});
      require(window.data() == part.data() && window.size() <= partBytes &&
          evidence->allocations == 1 && evidence->live == partBytes,
          "Sequential payload replaced its bounded original task allocation");
      output.write(window.data(), window.size());
      require(static_cast<bool>(output), "Actual sequential file sink failed");
      bytes += window.size();
      ++parts;
    }
    // EOF and full SHA-256 completion precede the sink's final close.
    reader.finish();
    output.close();
    require(static_cast<bool>(output) && parts == 13 && bytes == expected.size &&
        evidence->allocations == 1, "Sequential payload did not finish its complete ordered source");
  }
  require(evidence->live == 0 && evidence->releases == 1, "Sequential payload did not release its one part");
  std::ifstream observed(destination, std::ios::binary);
  require(inspectFileContent(observed, scratch) == expected,
      "Sequential private sink differs from independent actual original");

  // A normal partial consumer cannot declare successful payload completion.
  rewindFileContent(source);
  ExactFilePayloadReader partial(source, expected);
  partial.readNext(scratch);
  require(contentRejected([&] { partial.finish(); }), "Incomplete sequential payload finished");
  require(contentRejected([&] { partial.readNext(scratch); }),
      "Finished partial payload reader remained active");
  std::cout << "PASS 96 MiB opened sequential source and actual disk sink, 13 joined windows, "
               "one task allocation " << partBytes << " bytes, exact final digest and EOF" << '\n';
}

// Forward to the real opened file, recording only actual read sizes and
// checkpoint order. No payload buffer is introduced by this probe.
class ReadWindowProbe final : public std::streambuf {
 public:
  explicit ReadWindowProbe(std::streambuf& source) : source_(source) {}
  size_t reads() const noexcept { return reads_; }
  std::streamsize maximum() const noexcept { return maximum_; }

 protected:
  std::streamsize xsgetn(char* data, std::streamsize count) override {
    ++reads_;
    maximum_ = std::max(maximum_, count);
    return source_.sgetn(data, count);
  }
  int_type underflow() override { return source_.sgetc(); }
  int_type uflow() override { return source_.sbumpc(); }

 private:
  std::streambuf& source_;
  size_t reads_ = 0;
  std::streamsize maximum_ = 0;
};

void preparedArtifactOwnership(const std::filesystem::path& path) {
  constexpr size_t window = 64 * 1024;
  constexpr uint64_t bytes = kMaximumPreparedArtifactBytes;
  std::array<char, window> scratch{};
  for (size_t i = 0; i < scratch.size(); ++i) scratch[i] = static_cast<char>(i % 251);
  {
    std::ofstream output(path, std::ios::binary);
    for (uint64_t offset = 0; offset < bytes; offset += window) output.write(scratch.data(), scratch.size());
    output.close();
    require(static_cast<bool>(output), "Cannot create actual prepared artifact fixture");
  }
  std::ifstream original(path, std::ios::binary);
  const auto expected = inspectFileContent(original, scratch);
  require(expected.size == bytes && hex(expected.sha256) ==
      "77a0c90e19a4122c3bb62fa54f710f121a215a2123ea7f0b38ec1b1265bcac83",
      "Prepared original differs from independent SHA-256 golden");

  const auto destination = path.string() + ".published";
  for (bool transferred : {false, true}) {
    std::ifstream source(path, std::ios::binary);
    const auto uri = std::string(transferred ? "s3://" : "oss://") + "fixture-bucket/table/member.bin";
    const auto draft = ArtifactObjectDraft::inspectReserved(source, uri, expected, scratch, [] {});
    auto evidence = std::make_shared<PayloadEvidence>();
    auto pool = std::make_shared<PayloadPool>(evidence, bytes);
    ReadWindowProbe probe(*source.rdbuf());
    std::istream secondPass(&probe);
    size_t checkpoints = 0;
    auto payload = prepareArtifactPayload(secondPass, draft, pool, [&] { ++checkpoints; });
    require(probe.reads() == bytes / window && probe.maximum() == static_cast<std::streamsize>(window) &&
        checkpoints == probe.reads() + 2,
        "Prepared Native bytes did not retain bounded local progress");
    require(payload->size() == bytes && payload->data() == evidence->pointer &&
        evidence->live == bytes && evidence->allocations == 1,
        "Prepared Native payload differs from its one actual task allocation");
    pool.reset();
    require(!evidence->retired, "Prepared Native payload lost its original task pool");

    // The source-independent local sink models both joined ownership
    // modes. It sees the actual retained allocation, not a synthetic receipt.
    auto consume = [&](const auto& retained) {
      std::ofstream output(destination, std::ios::binary);
      for (uint64_t offset = 0; offset < bytes; offset += window) {
        require(evidence->live == bytes && !evidence->retired, "Joined upload lost its original payload");
        output.write(retained.data() + offset, window);
      }
      output.close();
      require(static_cast<bool>(output), "Actual prepared artifact sink did not complete");
    };
    if (transferred) {
      auto* handedOff = payload.release();
      consume(*handedOff);
      releasePreparedArtifactPayload<PayloadPool>(handedOff);
    } else {
      consume(*payload);
      payload.reset();
    }
    require(evidence->retired && evidence->live == 0 && evidence->allocations == evidence->releases,
        "Prepared Native upload did not release exact original ownership");
    std::ifstream observed(destination, std::ios::binary);
    require(inspectFileContent(observed, scratch) == expected, "Prepared local sink differs from original bytes");
  }

  // A regular task stop during the local preparation pass releases its
  // actual allocation without entering either provider publication.
  std::ifstream stoppingSource(path, std::ios::binary);
  const auto stoppingDraft = ArtifactObjectDraft::inspectReserved(stoppingSource,
      "oss://fixture-bucket/table/member.bin", expected, scratch, [] {});
  ReadWindowProbe stoppingProbe(*stoppingSource.rdbuf());
  std::istream stoppingPass(&stoppingProbe);
  auto stoppedMemory = std::make_shared<PayloadEvidence>();
  auto stoppedPool = std::make_shared<PayloadPool>(stoppedMemory, bytes);
  struct TaskStopped {};
  bool stopped = false;
  try {
    (void)prepareArtifactPayload(stoppingPass, stoppingDraft, stoppedPool, [&] {
      if (stoppingProbe.reads() == 3) throw TaskStopped{};
    });
  } catch (const TaskStopped&) {
    stopped = true;
  }
  require(stopped && stoppingProbe.reads() == 3 && stoppedMemory->allocations == 1 &&
      stoppedMemory->releases == 1 && stoppedMemory->live == 0,
      "Ordinary stopped preparation retained its allocation or read beyond its current window");
  stoppingSource.close();

  // An ordinary task with insufficient capacity does not create a new
  // payload or change the already opened source's position.
  std::ifstream source(path, std::ios::binary);
  const auto draft = ArtifactObjectDraft::inspectReserved(source, "oss://fixture-bucket/table/member.bin",
      expected, scratch, [] {});
  auto denied = std::make_shared<PayloadEvidence>();
  auto smallPool = std::make_shared<PayloadPool>(denied, bytes - 1);
  bool exhausted = false;
  try { (void)prepareArtifactPayload(source, draft, smallPool); }
  catch (const std::bad_alloc&) { exhausted = true; }
  require(exhausted && denied->allocations == 0 && source.tellg() == 0,
      "Prepared original bypassed its task allocation grant");
  source.close();

  // An ordinary incomplete source never leaves a live provider payload.
  std::istringstream shortSource("incomplete");
  auto incomplete = std::make_shared<PayloadEvidence>();
  auto incompletePool = std::make_shared<PayloadPool>(incomplete, bytes);
  require(contentRejected([&] { (void)prepareArtifactPayload(shortSource, draft, incompletePool); }),
      "Incomplete prepared artifact produced a transport payload");
  require(incomplete->live == 0 && incomplete->allocations == 1 && incomplete->releases == 1,
      "Unconfirmed local read failed to release its original task allocation");

  // The same 64 MiB transport limit remains authoritative. A normal
  // oversized local member is not admitted by this single-PUT component.
  write(path, "x", std::ios::app);
  std::ifstream oversized(path, std::ios::binary);
  const auto oversizedDraft = ArtifactObjectDraft::inspect(oversized, "oss://fixture-bucket/table", "member", scratch);
  rewindFileContent(oversized);
  auto oversizedMemory = std::make_shared<PayloadEvidence>();
  auto oversizedPool = std::make_shared<PayloadPool>(oversizedMemory, bytes + 1);
  bool rejected = false;
  try { (void)prepareArtifactPayload(oversized, oversizedDraft, oversizedPool); }
  catch (const std::runtime_error&) { rejected = true; }
  require(rejected && oversizedDraft.content().size == bytes + 1 && oversizedMemory->allocations == 0,
      "Shared preparation widened the qualified single-PUT limit");
  std::cout << "PASS 64 MiB actual original artifact, SHA-256=" << hex(expected.sha256)
            << ", one task allocation for each joined borrow and ABI transfer, 1024 joined 64 KiB read windows, "
               "1026 liveness checks, normal task stop after three windows releases allocation, unchanged limits\n";
}


void ordinaryLocalArtifactPublication(const std::filesystem::path& directory) {
  constexpr size_t window = 64 * 1024;
  constexpr size_t windows = 256;
  constexpr size_t bytes = windows * window;
  const auto original = directory / "publication-source.bin";
  const auto staging = directory / "publication";
  const std::string block(window, 'p');
  {
    std::ofstream output(original, std::ios::binary);
    for (size_t i = 0; i < windows; ++i) output.write(block.data(), block.size());
    output.close();
    require(static_cast<bool>(output), "Cannot prepare ordinary local artifact");
  }
  std::ifstream source(original, std::ios::binary);
  std::vector<char> scratch(window);
  const auto draft = ArtifactObjectDraft::inspect(source, staging.string(), "member", scratch);
  const std::filesystem::path target(draft.uri());
  require(draft.content().size == bytes && hex(draft.content().sha256) ==
      "40fea11d72cd8d9146e0d0c2a80f40befaf10e6096623ca58eb8a2996a0f9bc8",
      "Ordinary original differs from independent exact identity");

  struct OrdinaryTaskStopped {};
  size_t checkpoints = 0;
  bool stopped = false;
  try {
    publishLocalArtifact(source, target, draft.content(), scratch, [&] {
      require(!std::filesystem::exists(target), "Unconfirmed local draft became visible");
      if (++checkpoints == 8) throw OrdinaryTaskStopped{};
    });
  } catch (const OrdinaryTaskStopped&) {
    stopped = true;
  }
  require(stopped && checkpoints == 8 && !std::filesystem::exists(target) &&
      std::filesystem::is_empty(staging), "Stopped local task published data or retained its private draft");

  // Both legitimate equivalent publishers finish their own exact content
  // before competing to publish the immutable name. Neither replaces it.
  std::barrier ready(2);
  std::array<std::exception_ptr, 2> failure;
  std::array<size_t, 2> progress{};
  std::array<std::jthread, 2> writers;
  for (size_t i = 0; i < writers.size(); ++i) {
    writers[i] = std::jthread([&, i] {
      bool joined = false;
      try {
        std::ifstream reopened(original, std::ios::binary);
        std::vector<char> buffer(window);
        publishLocalArtifact(reopened, target, draft.content(), buffer, [&] {
          const auto count = ++progress[i];
          if (count < 2 * windows + 4) {
            require(!std::filesystem::exists(target), "Unsealed local artifact became visible");
          }
          if (count == 2 * windows + 4) {
            joined = true;
            ready.arrive_and_wait();
          }
        });
      } catch (...) {
        failure[i] = std::current_exception();
        if (!joined) ready.arrive_and_drop();
      }
    });
  }
  for (auto& writer : writers) writer.join();
  for (const auto& error : failure) {
    if (error) std::rethrow_exception(error);
  }
  require(std::filesystem::file_size(target) == bytes &&
      std::filesystem::hard_link_count(target) == 1 &&
      std::distance(std::filesystem::directory_iterator(staging),
          std::filesystem::directory_iterator()) == 1,
      "Equivalent publishers left more than one final object or a private draft");
  std::ifstream observed(target, std::ios::binary);
  require(inspectFileContent(observed, scratch) == draft.content(),
      "Independently reopened local winner differs from original identity");
  observed.close();

  // An independent regular replay observes the same physical object, not
  // a replacement write; a retained observer can still read all its bytes.
  const auto retained = staging / "retained-observation";
  std::filesystem::create_hard_link(target, retained);
  std::ifstream retry(original, std::ios::binary);
  publishLocalArtifact(retry, target, draft.content(), scratch);
  require(std::filesystem::equivalent(target, retained),
      "An ordinary equivalent replay replaced the actual winner inode");
  std::filesystem::remove(retained);
  require(std::filesystem::hard_link_count(target) == 1,
      "Ordinary replay left an extra private draft");
  std::cout << "PASS 16 MiB ordinary local artifact: stopped after three windows with no final object/draft; "
               "two independent joined publishers, one exact final inode, SHA-256="
            << hex(draft.content().sha256) << ", bounded 64 KiB windows, independent reopen and replay\n";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc != 2 && (argc != 3 || (std::string_view(argv[2]) != "whole-verification" &&
      std::string_view(argv[2]) != "prepared-upload" &&
      std::string_view(argv[2]) != "local-publication"))) return 2;
  try {
    const std::filesystem::path directory(argv[1]);
    if (argc == 3 && std::string_view(argv[2]) == "prepared-upload") {
      preparedArtifactOwnership(directory / "prepared.bin");
      return 0;
    }
    if (argc == 3 && std::string_view(argv[2]) == "local-publication") {
      ordinaryLocalArtifactPublication(directory);
      return 0;
    }
    wholeFileVerification(directory / "whole.bin");
    if (argc == 3) return 0;
    exactLocalPayload();
    ordinaryReadFailures();
    changedRealFile(directory / "changed.bin");
    originalOpenedFileSurvivesOrdinaryRotation(directory / "rotated.bin");
    boundedLargeFile(directory / "large.bin");
    sequentialPreparedParts(directory / "large.bin");
    finalRangePublicationCheckpoint(directory / "final-range.bin");
    preparedArtifactOwnership(directory / "prepared.bin");
    ordinaryLocalArtifactPublication(directory);
    std::cout << "PASS source identity, bounded exact copy, clean EOF, normal I/O failure, rotation and returned range\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
