#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include "engine/delete/io/PuffinRangeReader.h"
using pangrova::delete_filter::io::PuffinRangeReader;
int main(int argc, char** argv) {
  if (argc != 5) return 2;
  const auto size = std::filesystem::file_size(argv[1]);
  std::ifstream data(argv[1], std::ios::binary), offsets(argv[2]), golden(argv[3], std::ios::binary);
  uint64_t offset, length;
  if (!(offsets >> offset >> length)) return 2;
  std::string expected{std::istreambuf_iterator<char>(golden), {}};
  uint64_t calls = 0, bytes = 0;
  auto read = [&](uint64_t where, uint64_t count) {
    data.seekg(where);
    std::string buf(count, '\0');
    if (!data.read(buf.data(), count)) throw std::runtime_error("truncated file");
    ++calls;
    bytes += count;
    return buf;
  };
  const std::string mode(argv[4]);
  const auto start = std::chrono::steady_clock::now();
  std::string selected;
  if (mode == "whole") {
    auto buf = read(0, size);
    selected = buf.substr(offset, length);
  } else if (mode == "range") {
    const auto footer = PuffinRangeReader::footer(size, read);
    selected = PuffinRangeReader::bitmap(size, footer.dataEnd, offset, length, read);
  } else
    return 1;
  if (selected != expected) return 1;
  std::cout << "PASS dense-same-Iceberg-object " << mode << " file_bytes=" << size
            << " selected=" << selected.size() << " calls=" << calls << " bytes_read=" << bytes
            << " elapsed_us="
            << std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start)
                   .count()
            << " oracle=Iceberg-SDK\n";
}
