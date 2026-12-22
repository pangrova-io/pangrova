#include "engine/resource/oss/OssPutReceipt.h"
#include <cassert>
#include <iostream>
#include <string>
using pangrova::resource::OssPutReceipt;
int main() {
  for (const auto& expected : {std::string("ack-original"), std::string("ack-new"), std::string(1024, 'x')}) {
    OssPutReceipt result;
    assert(result.observe("HTTP/1.1 200 OK\r\n"));
    assert(result.observe("Content-Length: 0\r\n"));
    assert(result.observe("X-Oss-Version-Id: " + expected + "\r\n"));
    assert(result.observe("\r\n"));
    assert(result.admitted() && result.version() == expected);
  }
  std::cout << "OSS original provider receipt: three positive cases passed\n";
}
