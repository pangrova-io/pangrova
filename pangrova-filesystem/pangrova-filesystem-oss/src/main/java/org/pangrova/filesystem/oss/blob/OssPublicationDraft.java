package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.HexFormat;

import org.pangrova.filesystem.api.blob.BlobObjectId;

/** Private upload snapshot; SHA-256 binds identity, MD5 is only the OSS Content-MD5 transport checksum. */
record OssPublicationDraft(Path path, List<String> partChecksums) implements AutoCloseable {
    private static final int BUFFER_SIZE = 64 * 1024;

    static OssPublicationDraft copy(BlobObjectId object, Path source, OssBlobPartPlan plan) throws IOException {
        if (plan.length() != object.size()) throw new IllegalArgumentException("OSS draft length differs from plan");
        Path draft = Files.createTempFile("pangrova-oss-publish-", ".draft");
        try {
            MessageDigest sha256 = digest("SHA-256");
            var checksums = new ArrayList<String>(plan.partCount());
            try (var input = Files.newInputStream(source, LinkOption.NOFOLLOW_LINKS);
                 var output = Files.newOutputStream(draft, LinkOption.NOFOLLOW_LINKS)) {
                byte[] buffer = new byte[(int) Math.min(BUFFER_SIZE, object.size())];
                for (int part = 0; part < plan.partCount(); part++) {
                    long remaining = plan.partLength(part);
                    MessageDigest md5 = digest("MD5");
                    while (remaining > 0) {
                        int count = input.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                        if (count < 1) throw new IOException("OSS staging ended before its exact length");
                        output.write(buffer, 0, count);
                        sha256.update(buffer, 0, count);
                        md5.update(buffer, 0, count);
                        remaining -= count;
                    }
                    checksums.add(Base64.getEncoder().encodeToString(md5.digest()));
                }
                if (input.read() != -1) throw new IOException("OSS staging exceeds object size");
            }
            if (!HexFormat.of().formatHex(sha256.digest()).equals(object.checksum())) {
                throw new IOException("OSS staging does not match object size/SHA-256");
            }
            return new OssPublicationDraft(draft, List.copyOf(checksums));
        } catch (IOException | RuntimeException | Error failure) {
            try {
                Files.delete(draft);
            } catch (IOException | RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    static MessageDigest digest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Required JDK digest is unavailable", failure);
        }
    }

    @Override
    public void close() throws IOException {
        Files.delete(path);
    }
}
