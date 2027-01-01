package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** The single immutable pre-transport manifest of an ordinary (non-exclusive) Paimon write cohort. */
public final class PaimonInsertRoster {
    public static final ByteString WINDOW = ByteString.copyFromUtf8("paimon-insert-cohort/v2");
    private static final ByteString MANIFEST = ByteString.copyFromUtf8("PANGROVA-PAIMON-ISSUANCE-V2\0");
    private static final ByteString MEMBER = ByteString.copyFromUtf8("PANGROVA-PAIMON-ISSUED-MEMBER-V2\0");
    private static final ByteString WORKERS = ByteString.copyFromUtf8("PANGROVA-PAIMON-ISSUED-WORKERS-V2\0");

    public record Issued(TaskAdmissionSealRequest seal, ByteString allocation, ByteString output) {
        public Issued {
            Objects.requireNonNull(seal);
            var attempt = seal.getAttempt();
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            if (!attempt.hasExecutionOwner() || !attempt.hasWorkerExecutionIdentity() || attempt.getStageId() < 0
                    || attempt.getPartitionId() < 0 || attempt.getTaskId().isBlank()
                    || allocation.size() != 32 || output.size() != 32 || seal.getDeadlineEpochMs() <= 0) throw invalid();
        }
        public static Issued of(TaskAdmissionSealRequest seal, String allocation, String output) {
            return new Issued(seal, ByteString.copyFrom(HexFormat.of().parseHex(allocation)),
                    ByteString.copyFrom(HexFormat.of().parseHex(output)));
        }
        public ByteString worker() { return hash(seal.getAttempt().getWorkerExecutionIdentity().toByteString()); }
        public ByteString commitment(int ordinal) {
            return hash(MEMBER.concat(octet(ordinal)).concat(hash(seal.toByteString()))
                    .concat(hash(seal.getAttempt().toByteString())).concat(seal.getCanonicalRequestChecksum().getDigest())
                    .concat(worker()).concat(allocation).concat(output));
        }
    }

    private final List<Issued> issued;
    private final ByteString manifest;
    private final ByteString participants;
    private final long deadline;

    /** Require one complete original stage with distinct tasks, allocations and exact output. */
    public PaimonInsertRoster(List<Issued> ordered) {
        issued = List.copyOf(ordered);
        int count = issued.size();
        if (count < 2 || count > PaimonAppendWinner.MAX_ELECTED) throw invalid();
        var first = issued.get(0);
        var origin = first.seal().getAttempt();
        var tasks = new HashSet<String>();
        var allocations = new HashSet<ByteString>();
        var participantsBuffer = ByteString.newOutput();
        var manifestBuffer = ByteString.newOutput();
        long earliest = Long.MAX_VALUE;
        try {
            MANIFEST.writeTo(manifestBuffer); manifestBuffer.write(count);
            WORKERS.writeTo(participantsBuffer); participantsBuffer.write(count);
            for (int i = 0; i < count; i++) {
                var member = issued.get(i);
                var attempt = member.seal().getAttempt();
                if (!origin.getExecutionOwner().equals(attempt.getExecutionOwner())
                        || !origin.getQueryOrJobId().equals(attempt.getQueryOrJobId())
                        || origin.getStageId() != attempt.getStageId()
                        || origin.getPlanEpoch() != attempt.getPlanEpoch()
                        || origin.getControlEpoch() != attempt.getControlEpoch()
                        || i != attempt.getPartitionId() || !first.output().equals(member.output())
                        || !tasks.add(attempt.getTaskId()) || !allocations.add(member.allocation())) throw invalid();
                member.commitment(i).writeTo(manifestBuffer);
                member.worker().writeTo(participantsBuffer);
                earliest = Math.min(earliest, member.seal().getDeadlineEpochMs());
            }
        } catch (java.io.IOException impossible) { throw new AssertionError(impossible); }
        this.manifest = manifestBuffer.toByteString();
        this.participants = hash(participantsBuffer.toByteString());
        this.deadline = earliest;
    }

    // 0xff cannot be the first byte of the existing bounded u16 tenant field.
    public static final ByteString TAG = ByteString.copyFrom(new byte[] {(byte)0xff, 'P','W','C'});
    public static final int EXTENT = 4 + 2 + 32 + 32 + 32;
    public ByteString extension(int ordinal) {
        return TAG.concat(ByteString.copyFrom(new byte[] {(byte)count(), (byte)ordinal}))
                .concat(digest()).concat(participants).concat(member(ordinal).allocation());
    }
    public static boolean extendedSelection(ByteString selection) {
        int n = selection.size() - EXTENT;
        return n >= 0 && selection.substring(n, n + TAG.size()).equals(TAG);
    }
    public int count() { return issued.size(); }
    public Issued member(int ordinal) { return issued.get(ordinal); }
    public ByteString manifest() { return manifest; }
    public ByteString digest() { return hash(manifest); }
    public ByteString participants() { return participants; }
    public long deadlineEpochMillis() { return deadline; }

    private static ByteString octet(int value) {
        if (value < 0 || value >= PaimonAppendWinner.MAX_ELECTED) throw invalid();
        return ByteString.copyFrom(new byte[] {(byte) value});
    }

    private static ByteString hash(ByteString wire) {
        return org.pangrova.protocol.checksum.ProtocolChecksums.sha256(wire).getDigest();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid original Paimon writer cohort");
    }
}
