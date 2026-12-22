// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "engine/resource/local/LocalArtifactPublication.h"

#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <string>
#include <system_error>
#include <utility>

#include <fcntl.h>
#include <unistd.h>

namespace pangrova::resource {
namespace {

[[noreturn]] void localError(const char* operation, int error) {
  throw std::system_error(error, std::generic_category(), operation);
}

class LocalDescriptor final {
 public:
  explicit LocalDescriptor(int descriptor) : descriptor_(descriptor) {}
  ~LocalDescriptor() {
    if (descriptor_ >= 0) (void)::close(descriptor_);
  }
  LocalDescriptor(const LocalDescriptor&) = delete;
  LocalDescriptor& operator=(const LocalDescriptor&) = delete;

  int get() const noexcept { return descriptor_; }

  void sync() const {
    while (::fsync(descriptor_) != 0) {
      if (errno != EINTR) localError("Sync local artifact", errno);
    }
  }

  void close() {
    const auto descriptor = std::exchange(descriptor_, -1);
    if (::close(descriptor) != 0) localError("Close local artifact", errno);
  }

 private:
  int descriptor_;
};

int makeDraft(std::string& path) {
  const auto descriptor = ::mkstemp(path.data());
  if (descriptor < 0) localError("Create private local artifact draft", errno);
  return descriptor;
}

class LocalArtifactDraft final {
 public:
  explicit LocalArtifactDraft(const std::filesystem::path& directory)
      : path_((directory / ".pangrova-artifact-XXXXXX").string()),
        descriptor_(makeDraft(path_)) {}
  ~LocalArtifactDraft() {
    // Exception cleanup can only retire the draft created by this owner.
    // A linked final name is never removed here, even if acknowledgment fails.
    if (!path_.empty()) (void)::unlink(path_.c_str());
  }
  LocalArtifactDraft(const LocalArtifactDraft&) = delete;
  LocalArtifactDraft& operator=(const LocalArtifactDraft&) = delete;

  void append(std::string_view bytes) {
    while (!bytes.empty()) {
      const auto count = ::write(descriptor_.get(), bytes.data(), bytes.size());
      if (count < 0) {
        if (errno == EINTR) continue;
        localError("Write private local artifact draft", errno);
      }
      if (count == 0) throw std::runtime_error("Private local artifact draft made no progress");
      bytes.remove_prefix(static_cast<size_t>(count));
    }
  }

  void seal() {
    descriptor_.sync();
    descriptor_.close();
  }

  bool linkTo(const std::filesystem::path& target) const {
    // The same-directory hard link publishes a sealed inode exclusively.
    // Ordinary rename(false) of the pinned Velox local provider checks
    // existence then renames, and cannot provide this single operation.
    if (::link(path_.c_str(), target.c_str()) == 0) return true;
    if (errno == EEXIST) return false;
    localError("Publish private local artifact draft", errno);
  }

  void retire() {
    if (::unlink(path_.c_str()) != 0) localError("Retire private local artifact draft", errno);
    path_.clear();
  }

 private:
  std::string path_;
  LocalDescriptor descriptor_;
};

void syncDirectory(const std::filesystem::path& directory) {
  const int descriptor = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY);
  if (descriptor < 0) localError("Open local artifact directory", errno);
  LocalDescriptor owner(descriptor);
  owner.sync();
  owner.close();
}

void observeExisting(const std::filesystem::path& path, const FileContentIdentity& expected,
    std::span<char> scratch, const std::function<void()>& checkpoint) {
  if (checkpoint) checkpoint();
  std::ifstream input(path, std::ios::binary);
  if (!input) throw FileContentError("Cannot reopen immutable local artifact");
  // Bound the replay to the original known length and a clean EOF check.
  copyExactFileContent(input, expected, scratch, [](std::string_view) {}, checkpoint);
}

}  // namespace

void publishLocalArtifact(std::istream& source, const std::filesystem::path& path,
    const FileContentIdentity& expected, std::span<char> scratch,
    const std::function<void()>& checkpoint) {
  if (!path.is_absolute() || path.filename().empty() || expected.size == 0 ||
      expected.sha256.size() != 32 || scratch.empty()) {
    throw std::invalid_argument("Local artifact publication requires an exact path and content identity");
  }
  if (checkpoint) checkpoint();
  const auto directory = path.parent_path();
  if (std::filesystem::exists(path)) {
    observeExisting(path, expected, scratch, checkpoint);
    syncDirectory(directory);
    return;
  }

  std::filesystem::create_directories(directory);
  LocalArtifactDraft draft(directory);
  rewindFileContent(source);
  copyExactFileContent(source, expected, scratch,
      [&](std::string_view bytes) { draft.append(bytes); }, checkpoint);
  draft.seal();
  // No checkpoint after a successful exclusive publication: finish its
  // joined acknowledgment. If another equivalent owner published first,
  // that original winner must instead be reopened and exactly observed.
  if (checkpoint) checkpoint();
  const bool published = draft.linkTo(path);
  draft.retire();
  if (!published) observeExisting(path, expected, scratch, checkpoint);
  syncDirectory(directory);
}

}  // namespace pangrova::resource
