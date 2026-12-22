#pragma once

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <unistd.h>

namespace pangrova::velox {

// Worker-local scratch belongs to one runner, not to a logical task ID.
class TaskSpillDirectory {
 public:
  TaskSpillDirectory() = default;
  TaskSpillDirectory(const TaskSpillDirectory&) = delete;
  TaskSpillDirectory& operator=(const TaskSpillDirectory&) = delete;

  ~TaskSpillDirectory() {
    std::error_code error;
    close(error);
  }

  void open(const std::filesystem::path& root) {
    if (root.empty()) throw std::invalid_argument("Task spill directory requires a Worker root");
    if (!path_.empty()) throw std::logic_error("Task spill directory is already open");
    std::filesystem::create_directories(root);
    auto candidate = (root / "velox-task-XXXXXX").string();
    if (::mkdtemp(candidate.data()) == nullptr) {
      const int error = errno;
      throw std::system_error(error, std::generic_category(), "Cannot create task spill directory");
    }
    path_ = std::move(candidate);
  }

  const std::string& path() const { return path_; }

  void close(std::error_code& error) {
    error.clear();
    if (path_.empty()) return;
    std::filesystem::remove_all(path_, error);
    if (!error) path_.clear();
  }

 private:
  std::string path_;
};

}  // namespace pangrova::velox
