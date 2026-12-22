#include "engine/velox/runner/TaskSpillDirectory.h"

#include <filesystem>
#include <fstream>

#include <gtest/gtest.h>

namespace pangrova::velox {
namespace {

TEST(TaskSpillDirectoryTest, OverlappingRunnersRetainIndependentScratch) {
  TaskSpillDirectory root;
  root.open(std::filesystem::temp_directory_path());
  TaskSpillDirectory oldAttempt;
  oldAttempt.open(root.path());
  const auto oldPath = std::filesystem::path(oldAttempt.path());

  std::filesystem::path currentPath;
  {
    TaskSpillDirectory currentAttempt;
    currentAttempt.open(root.path());
    currentPath = currentAttempt.path();
    EXPECT_NE(oldPath, currentPath);
    EXPECT_EQ(oldPath.parent_path(), currentPath.parent_path());
    std::ofstream(currentPath / "spill-page") << "current attempt";

    std::error_code error;
    oldAttempt.close(error);
    ASSERT_FALSE(error);
    EXPECT_FALSE(std::filesystem::exists(oldPath));
    EXPECT_TRUE(std::filesystem::exists(currentPath / "spill-page"));
    oldAttempt.close(error);
    EXPECT_FALSE(error);
  }
  EXPECT_FALSE(std::filesystem::exists(currentPath));
}

}  // namespace
}  // namespace pangrova::velox
