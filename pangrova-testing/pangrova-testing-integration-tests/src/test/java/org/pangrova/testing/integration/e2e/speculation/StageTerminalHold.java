package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Blocks only an explicitly armed original PUBLISH before it enters the real transport. */
record StageTerminalHold(Path root) implements ClientInterceptor {
    @Override public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method,
            CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override public void sendMessage(Q message) {
                if (message instanceof SourceAuthorityMutationRequest command && command.hasStageImport()
                        && Files.isRegularFile(root.resolve("hold-stage-publish"))) {
                    try {
                        var selected = original(command);
                        if (selected != null) {
                            var armed = root.resolve("hold-stage-publish");
                            if (Files.isRegularFile(armed) && Files.readString(armed).equals(selected.id().toString())) {
                                hold(armed, selected);
                            }
                        }
                    } catch (IOException malformed) {
                        throw new UncheckedIOException("Invalid Stage terminal gate evidence", malformed);
                    }
                }
                super.sendMessage(message);
            }
        };
    }

    private void hold(Path armed, Original original) throws IOException {
        var marker = root.resolve("held-publish-" + original.id());
        var observed = List.of(Long.toString(ProcessHandle.current().pid()), original.fingerprint(), original.manifest());
        if (!Files.exists(marker)) {
            var temporary = Files.createTempFile(root, "original-stage-", ".tmp");
            Files.write(temporary, observed);
            Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE);
        }
        if (!Files.readAllLines(marker).equals(observed)) throw new IOException("Stage original changed");
        long start = System.nanoTime();
        while (Files.isRegularFile(armed)) {
            if (System.nanoTime() - start >= Duration.ofMinutes(3).toNanos()) {
                throw Status.DEADLINE_EXCEEDED.withDescription("Stage test gate was not released").asRuntimeException();
            }
            try { Thread.sleep(20); } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                throw Status.CANCELLED.withCause(stop).asRuntimeException();
            }
        }
    }

    record Original(UUID id, String fingerprint, String manifest) {}

    /** Select the same canonical submitted import, positive original parent fence and actual 64-byte receipt. */
    static Original original(SourceAuthorityMutationRequest command) throws IOException {
        var envelope = command.getStageImport();
        if (!command.hasStageImport() || envelope.getSchemaVersion() != 1
                || envelope.getKind() != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE) {
            return null;
        }
        var body = envelope.getCanonicalOriginalBody();
        // A PUBLISH ends with one exact tag and two SHA-256 identities; ignore all unrelated methods unchanged.
        if (body.size() < 65 || body.byteAt(body.size() - 65) != 13) return null;
        try (var in = new DataInputStream(body.newInput())) {
            in.skipNBytes(32);
            if (in.readLong() <= 0) return null;
            in.skipNBytes(in.readUnsignedShort());
            in.skipNBytes(in.readUnsignedShort());
            if (in.readLong() >= 0) return null; // register / cancel have no fenced lifecycle change.
            int originalBytes = in.readUnsignedShort();
            if (originalBytes < 17 || originalBytes > 48 * 1024 || originalBytes > in.available()) {
                return null;
            }
            if (in.readUnsignedByte() != 1) return null;
            var id = new UUID(in.readLong(), in.readLong());
            in.skipNBytes(originalBytes - 17L);
            if (in.readLong() <= 0 || in.readUnsignedByte() != 13) return null;
            if (in.available() != 64) return null;
            var hex = HexFormat.of();
            return new Original(id, hex.formatHex(in.readNBytes(32)), hex.formatHex(in.readNBytes(32)));
        } catch (java.io.EOFException notStagePublication) {
            return null;
        }
    }
}
