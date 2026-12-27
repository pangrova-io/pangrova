package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.attribute.PosixFilePermission;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Explicit deployment synchronization only; the first authenticated Meta RPC remains authoritative. */
public final class MetaEnrollmentReadiness {
    private static final Logger LOG = LoggerFactory.getLogger(MetaEnrollmentReadiness.class);
    private static final LinkOption NOFOLLOW = LinkOption.NOFOLLOW_LINKS;
    private static final Duration MAX_WAIT = Duration.ofMinutes(10);

    private MetaEnrollmentReadiness() {}

    /** Wait for the operator's exact newly published process and configured original TLS leaf. */
    public static void await(Path directory, ProcessIncarnationStore.Identity process,
            MetaDeploymentSettings settings, Duration timeout) throws IOException, CertificateException,
            InterruptedException {
        String digest;
        try (var input = Files.newInputStream(settings.certificateChain())) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            digest = Sha256Digests.sha256Hex(leaf.getEncoded());
        }
        await(directory, process, digest, timeout);
    }

    /** Await a marker for the exact leaf selected before startup, without reopening a mutable certificate path. */
    public static void await(Path directory, ProcessIncarnationStore.Identity process,
            String digest, Duration timeout) throws IOException, InterruptedException {
        if (timeout.isZero() || timeout.isNegative() || timeout.compareTo(MAX_WAIT) > 0
                || !digest.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Invalid Meta enrollment synchronization parameters");
        }
        if (!Files.isDirectory(directory, NOFOLLOW) || !directory.toAbsolutePath().normalize()
                .equals(directory.toRealPath())) {
            throw new IOException("Meta enrollment synchronization requires a canonical local directory");
        }
        requireProtected(directory);
        var owner = Files.getOwner(directory, NOFOLLOW);
        String file = canonicalUuid(process.ownershipDomainId()) + "." + canonicalUuid(process.incarnationId())
                + "." + digest + ".ready";
        Path marker = directory.resolve(file);
        long start = System.nanoTime();
        long nanos = timeout.toNanos();
        try (var watcher = directory.getFileSystem().newWatchService()) {
            directory.register(watcher, StandardWatchEventKinds.ENTRY_CREATE);
            LOG.info("event=meta_enrollment_wait admissionDomainId={} incarnationId={} leafSha256={}",
                    process.ownershipDomainId(), process.incarnationId(), digest);
            while (true) {
                if (System.nanoTime() - start >= nanos) break;
                if (Files.exists(marker, NOFOLLOW)) {
                    if (!Files.isRegularFile(marker, NOFOLLOW)
                            || !owner.equals(Files.getOwner(marker, NOFOLLOW))) {
                        throw new IOException("Invalid Meta enrollment readiness signal");
                    }
                    requireProtected(marker);
                    if (Files.size(marker) != 0) throw new IOException("Expected empty synchronization marker");
                    if (System.nanoTime() - start >= nanos) break;
                    return;
                }
                long remaining = nanos - (System.nanoTime() - start);
                if (remaining <= 0) break;
                var key = watcher.poll(remaining, TimeUnit.NANOSECONDS);
                if (key == null) break;
                key.pollEvents();
                if (!key.reset()) throw new IOException("Meta enrollment directory no longer available");
            }
        }
        throw new IOException("Timed out awaiting external Meta enrollment synchronization");
    }

    private static String canonicalUuid(String text) {
        String canonical = UUID.fromString(text).toString();
        if (!canonical.equals(text)) throw new IllegalArgumentException("Invalid process identity");
        return canonical;
    }

    private static void requireProtected(Path path) throws IOException {
        var mode = Files.getPosixFilePermissions(path, NOFOLLOW);
        if (mode.contains(PosixFilePermission.GROUP_WRITE) || mode.contains(PosixFilePermission.OTHERS_WRITE)) {
            throw new IOException("Enrollment synchronization path permits other writers");
        }
    }
}
