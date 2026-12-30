package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Evidence emitted by the real successor Coordinator, never by an in-process imitation of the scheduler. */
public final class PaimonPreparedRecoveryProcess {
    private PaimonPreparedRecoveryProcess() {}

    public record Cut(UUID table, UUID run, long originalEpoch, String originalFingerprint, long snapshot, String preparedProof,
            String incarnation, long executionFence, long successorEpoch, UUID successorAttempt, long pid) {
        public List<String> lines() {
            return List.of(table.toString(), run.toString(), Long.toString(originalEpoch), originalFingerprint,
                    Long.toString(snapshot), preparedProof, incarnation, Long.toString(executionFence),
                    Long.toString(successorEpoch), successorAttempt.toString(), Long.toString(pid));
        }
        public static Cut read(Path marker) throws IOException {
            var s = Files.readAllLines(marker);
            if (s.size() != 11) throw new IOException("Incomplete Paimon cut");
            return new Cut(UUID.fromString(s.get(0)), UUID.fromString(s.get(1)), Long.parseLong(s.get(2)), s.get(3),
                    Long.parseLong(s.get(4)), s.get(5), s.get(6), Long.parseLong(s.get(7)), Long.parseLong(s.get(8)),
                    UUID.fromString(s.get(9)), Long.parseLong(s.get(10)));
        }
    }

    /** Runs in the actual replacement Coordinator. It observes only the original, already-published run. */
    public static ClientInterceptor observeMetaTermination(Path directory) {
        return new MetaTermination(directory);
    }

    /** Observe real, confirmed post-publish CAS receipts. Absence of more work is not a retirement certificate. */
    private record MetaTermination(Path directory) implements ClientInterceptor {
        @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> operation,
                CallOptions options, Channel channel) {
            return new SimpleForwardingClientCall<>(channel.newCall(operation, options)) {
                private volatile ExecutionOwnerMutationRequest request;
                private volatile Cut expected;
                @Override public void sendMessage(Q message) {
                    if (message instanceof ExecutionOwnerMutationRequest value
                            && (value.hasRetireOwner() || value.hasReleaseLeadership())
                            && (Files.isRegularFile(directory.resolve("published")) || Files.isRegularFile(directory.resolve("failed-cut")))) {
                        try {
                            var original = Cut.read(directory.resolve(Files.isRegularFile(directory.resolve("failed-cut"))
                                    ? "failed-cut" : "published"));
                            if (ProcessHandle.current().pid() == original.pid()
                                    && value.getOwner().getIdentity().getIncarnation().equals(original.incarnation())
                                    && (matchesRetirement(value, original) || matchesRelease(value, original))) {
                                expected = original;
                                request = value;
                            }
                        } catch (IOException malformed) { throw new UncheckedIOException(malformed); }
                    }
                    super.sendMessage(message);
                }
                @Override public void start(Listener<S> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        @Override public void onMessage(S message) {
                            var selected = expected;
                            var original = request;
                            if (selected != null && original != null
                                    && message instanceof ExecutionOwnerMutationResponse result && result.hasReceipt()) {
                                var ack = result.getReceipt();
                                if (!ack.getOwner().equals(original.getOwner()) || !ack.getOperationId().equals(original.getOperationId())
                                        || !ack.getIntentSha256().equals(original.getIntentSha256())
                                        || !ack.getOriginalDeadline().equals(original.getAbsoluteDeadline()) || ack.getAppliedRevision() <= 0) {
                                    throw new IllegalStateException("Paimon successor received foreign terminal evidence");
                                }
                                if (original.hasRetireOwner()) {
                                    var actual = ack.getAnchor();
                                    var grant = actual.getAnchor();
                                    if (!ack.hasAnchor() || !actual.getRetired() || !grant.getExecutionId().equals(selected.run().toString())
                                            || !grant.getOwnerIncarnation().equals(selected.incarnation())
                                            || !grant.getOwnerId().equals(original.getRetireOwner().getExpected().getOwnerId())
                                            || grant.getFencingToken() != selected.executionFence()) {
                                        throw new IllegalStateException("Wrong Paimon execution retirement");
                                    }
                                } else {
                                    var lease = ack.getLeadership();
                                    var term = original.getReleaseLeadership();
                                    if (!ack.hasLeadership() || !lease.getReleased() || !lease.getHolder().equals(original.getOwner())
                                            || lease.getPurpose() != term.getPurpose() || !lease.getTable().equals(term.getTable())
                                            || lease.getEpoch() != selected.successorEpoch()) {
                                        throw new IllegalStateException("Wrong Paimon table lease release");
                                    }
                                }
                                var label = original.hasRetireOwner() ? "retired" : "lease-released";
                                try {
                                    var file = Files.createTempFile(directory, label, ".part");
                                    Files.write(file, List.of(selected.run().toString(), selected.table().toString(),
                                            selected.incarnation(), Long.toString(selected.executionFence()), Long.toString(selected.successorEpoch()),
                                            selected.successorAttempt().toString(), Long.toString(ack.getAppliedRevision()),
                                            HexFormat.of().formatHex(ack.getIntentSha256().toByteArray())));
                                    String suffix=Files.isRegularFile(directory.resolve("failed-cut")) ? "-"+selected.executionFence() : "";
                                    Files.move(file, directory.resolve(label+suffix), StandardCopyOption.ATOMIC_MOVE);
                                } catch (IOException malformed) { throw new UncheckedIOException(malformed); }
                            }
                            super.onMessage(message);
                        }
                    }, headers);
                }
            };
        }

        private static boolean matchesRetirement(ExecutionOwnerMutationRequest request, Cut cut) {
            var grant = request.getRetireOwner().getExpected();
            return request.hasRetireOwner() && request.getExecutionId().equals(cut.run().toString())
                    && grant.getFencingToken() == cut.executionFence() && grant.getOwnerIncarnation().equals(cut.incarnation());
        }

        private static boolean matchesRelease(ExecutionOwnerMutationRequest request, Cut cut) {
            var lease = request.getReleaseLeadership();
            return request.hasReleaseLeadership() && lease.getPurpose() == LeadershipPurpose.TABLE_MAINTENANCE
                    && lease.getEpoch() == cut.successorEpoch() && lease.getTable().getTableId().equals(id(cut.table()))
                    && lease.getTable().getAttemptId().equals(id(cut.successorAttempt()));
        }

        private static ByteString id(UUID id) {
            return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array());
        }
    }
}
