// Real bounded local file and OpenSSL identity component; no provider SDK.
#include "engine/resource/FileContentIdentity.h"

#include <array>
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <streambuf>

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
  copyExactFileContent(source, identity, scratch, [&](std::string_view chunk) {
    require(chunk.size() <= scratch.size(), "Copy exceeded borrowed scratch");
    consumed.append(chunk);
    ++calls;
  });
  require(calls == chunks && consumed.finish() == identity, "Bounded large-file copy differs");
  struct rusage usage{};
  require(getrusage(RUSAGE_SELF, &usage) == 0, "Cannot measure qualification RSS");
  std::cout << "PASS 96 MiB actual local file, 64 KiB scratch, SHA-256=" << hex(identity.sha256)
            << ", peak RSS KiB=" << usage.ru_maxrss << '\n';
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  try {
    const std::filesystem::path directory(argv[1]);
    exactLocalPayload();
    ordinaryReadFailures();
    changedRealFile(directory / "changed.bin");
    originalOpenedFileSurvivesOrdinaryRotation(directory / "rotated.bin");
    boundedLargeFile(directory / "large.bin");
    std::cout << "PASS source identity, bounded exact copy, clean EOF, normal I/O failure, rotation and returned range\n";
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 1;
  }
}
