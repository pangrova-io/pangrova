// Read Iceberg v3 deletion vectors and standalone portable Roaring bitmaps.
// Task-owned I/O goes through the admitted metadata read context.
//
// Placement: delete/io/ — file reading and caching utilities.
#pragma once

#include <roaring.hh>
#include <roaring64map.hh>
#include <string>

namespace pangrova::velox {
class MetadataReadContext;
}

namespace pangrova::delete_filter::io {

// Reads deletion vector files and returns Roaring Bitmaps.
//
// Two formats are supported:
//   1. Iceberg v3 Puffin: magic("PFA1") → blobs → footer → magic("PFA1")
//      The matching blob payload contains the serialized Roaring Bitmap.
//   2. A raw portable bitmap payload (not a Paimon DeletionFile container).
//
// Thread-safety: all methods are stateless and thread-safe.
class DeletionVectorReader {
 public:
  DeletionVectorReader() = delete;

  // Read an Iceberg v3 deletion vector file in Puffin format.
  // Parses the Puffin container, extracts the matching blob payload,
  // and deserializes it as a Roaring Bitmap.
  //
  // Throws std::runtime_error on I/O failure or invalid Puffin format.
  static roaring::Roaring64Map readIcebergDV(
      const std::string& filePath, const std::string& dataFilePath = "",
      const pangrova::velox::MetadataReadContext* reads = nullptr);

  // Read a generic raw portable Roaring Bitmap payload.
  // Paimon snapshot deletion containers use PaimonSnapshotDeletionFilter.
  // The entire file content is deserialized as a Roaring Bitmap.
  //
  // Throws std::runtime_error on I/O failure or invalid bitmap data.
  static roaring::Roaring readRawRoaringBitmap(const std::string& filePath);

 private:
  // Parse Puffin footer to extract blob metadata.
  // Returns the offset and length of the matching blob payload.
  struct BlobLocation {
    int64_t offset;
    int64_t length;
    uint64_t cardinality;
  };
  static BlobLocation parsePuffinFooter(
      const std::string& json, uint64_t blobEnd, const std::string& dataFilePath);
};

}  // namespace pangrova::delete_filter::io
