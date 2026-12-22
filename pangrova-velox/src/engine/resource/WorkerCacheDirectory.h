#pragma once

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <filesystem>
#include <stdexcept>
#include <string_view>

namespace pangrova::resource {

// Hold the same lock for both kinds of Worker caches. A second process or a
// second cache must not restore, evict, or checkpoint files in this directory.
class WorkerCacheDirectory final {
 public:
  static constexpr std::string_view kLockFile = ".pangrova-cache.lock";

  explicit WorkerCacheDirectory(const std::filesystem::path& root) {
    std::filesystem::create_directories(root);
    if (std::filesystem::is_symlink(root) || !std::filesystem::is_directory(root)) {
      throw std::invalid_argument("Worker cache requires a dedicated local directory");
    }
    const auto lock = root / kLockFile;
    descriptor_ = ::open(lock.c_str(), O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (descriptor_ < 0) {
      throw std::runtime_error("Cannot open Worker cache ownership lock: " + lock.string());
    }
    struct stat info {};
    if (::fstat(descriptor_, &info) != 0 || !S_ISREG(info.st_mode) || info.st_nlink != 1 ||
        ::flock(descriptor_, LOCK_EX | LOCK_NB) != 0) {
      ::close(descriptor_);
      throw std::runtime_error("Cannot acquire exclusive Worker cache directory: " + root.string());
    }
  }

  ~WorkerCacheDirectory() {
    (void)::flock(descriptor_, LOCK_UN);
    (void)::close(descriptor_);
  }

  WorkerCacheDirectory(const WorkerCacheDirectory&) = delete;
  WorkerCacheDirectory& operator=(const WorkerCacheDirectory&) = delete;

 private:
  int descriptor_;
};

}  // namespace pangrova::resource
