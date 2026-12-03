package org.pangrova.testing.benchmark.storage;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Files;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
/** Write the comparison object and its independent read oracle with the same Iceberg SDK. */
public final class PuffinReadFixture {
  private PuffinReadFixture() {}
  public static void main(String[] args) throws Exception {
    byte[] bytes = new byte[1024 * 1024];
    new java.util.Random(142).nextBytes(bytes);
    try (var source = Puffin.read(Files.localInput(args[0])).build();
         var writer = Puffin.write(Files.localOutput(args[1])).build()) {
      for (int i = 0; i < 64; ++i)
        writer.write(new Blob("test-random-1MiB", List.of(), -1, -1, ByteBuffer.wrap(bytes), null, Map.of()));
      for (var pair : source.readAll(source.fileMetadata().blobs())) {
        var b = pair.first();
        writer.write(new Blob(b.type(), b.inputFields(), b.snapshotId(), b.sequenceNumber(), pair.second(),
            null, b.properties()));
      }
    }
    try (var input = Puffin.read(Files.localInput(args[1])).build()) {
      var blobs = input.fileMetadata().blobs();
      if (blobs.size() != 66)
        throw new AssertionError();
      var selected =
          blobs.stream()
              .filter(b -> "s3://fixture/a.parquet".equals(b.properties().get("referenced-data-file")))
              .findFirst()
              .orElseThrow();
      var semantic = input.readAll(List.of(selected)).iterator().next().second();
      byte[] result = new byte[semantic.remaining()];
      semantic.get(result);
      java.nio.file.Files.write(Path.of(args[2]), result);
      java.nio.file.Files.writeString(Path.of(args[3]), selected.offset() + " " + selected.length());
      System.out.println("PASS project-pinned Iceberg SDK wrote and read " + blobs.size()
          + " blobs, bytes=" + java.nio.file.Files.size(Path.of(args[1])) + " offset=" + selected.offset()
          + " selected=" + selected.length());
    }
  }
}
