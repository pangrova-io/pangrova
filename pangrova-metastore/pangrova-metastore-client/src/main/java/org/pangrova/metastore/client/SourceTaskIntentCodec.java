package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageWorker;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Canonical original source task and immutable frame transitions through command30. */
@Internal
public final class SourceTaskIntentCodec {
    private static final byte[] PLAN_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-TASK-PLAN-V17\0");
    private static final int COMMAND = 30;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_PARTITIONS = 256;
    private static final int MAX_ROWS = 4096;
    private static final long MAX_FRAME = 16L * 1024 * 1024;
    private static final long MAX_WINNER_FRAME = 4L * 1024 * 1024;
    private static final long MAX_WINNER_BYTES = 256L * 1024 * 1024;

    private SourceTaskIntentCodec() {}

    /** The exact same selected original native table, foreground admission and Coordinator anchor. */
    public record Owner(SourceIdentity source, DdlOwner coordinator, String principal, String admissionSha256,
            String authorizationSha256, long baseHeadRevision, long baseVersion, String schemaSha256) {
        public Owner {
            Objects.requireNonNull(source);
            Objects.requireNonNull(coordinator);
            if (baseHeadRevision <= 0 || baseVersion <= 0) {
                throw invalid();
            }
            digestBytes(admissionSha256);
            digestBytes(authorizationSha256);
            digestBytes(schemaSha256);
        }
    }

    public record Partition(int stage, int partition) implements Comparable<Partition> {
        public Partition {
            if (stage < 0 || partition < 0) {
                throw invalid();
            }
        }
        @Override
        public int compareTo(Partition other) {
            int byStage = Integer.compare(stage, other.stage);
            return byStage != 0 ? byStage : Integer.compare(partition, other.partition);
        }
    }

    public record Plan(Owner owner, String logicalAllocationSha256, ObjectRef exactWriteBinding,
            List<Partition> partitions) {
        public Plan {
            Objects.requireNonNull(owner);
            digestBytes(logicalAllocationSha256);
            Objects.requireNonNull(exactWriteBinding).requireLimit(MAX_FRAME);
            partitions = List.copyOf(partitions);
            if (partitions.isEmpty() || partitions.size() > MAX_PARTITIONS) {
                throw invalid();
            }
            for (int i = 1; i < partitions.size(); i++) {
                if (partitions.get(i - 1).compareTo(partitions.get(i)) >= 0) {
                    throw invalid();
                }
            }
        }

        /** Same original selected plan identity; not itself a task admission. */
        public String commitment() {
            return java.util.HexFormat.of().formatHex(hash(PLAN_DOMAIN, encode(out -> writePlan(out, this))));
        }
    }

    public record IssueBody(String execution, String task, Partition partition, String planSha256,
            StageWorker worker, String admissionSealSha256, String attemptSha256, String issuedTaskSha256,
            String physicalInventorySha256, ObjectRef exactRequest, long deadlineEpochMs) {
        public IssueBody {
            Objects.requireNonNull(partition);
            Objects.requireNonNull(worker);
            if (deadlineEpochMs <= 0) {
                throw invalid();
            }
            for (String digest : List.of(planSha256, admissionSealSha256, attemptSha256, issuedTaskSha256,
                    physicalInventorySha256)) {
                digestBytes(digest);
            }
            Objects.requireNonNull(exactRequest).requireLimit(MAX_FRAME);
        }
    }

    public record Terminal(long reportSequence, String reportSha256, ObjectRef winner,
            long rows, long bytes, int objects) {
        public Terminal {
            if (reportSequence <= 0 || rows <= 0 || rows > MAX_ROWS || bytes <= 0 || bytes > MAX_WINNER_BYTES
                    || objects <= 0 || objects > MAX_PARTITIONS) {
                throw invalid();
            }
            digestBytes(reportSha256);
            Objects.requireNonNull(winner).requireLimit(MAX_WINNER_FRAME);
        }
    }

    public sealed interface Action permits FreezePlan, Issue, Finish, Elect {
        int tag();
        default boolean mayEnterIo() { return false; }
    }

    public record FreezePlan() implements Action {
        @Override public int tag() { return 1; }
    }

    public record Issue(IssueBody body) implements Action {
        @Override public int tag() { return 2; }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record Finish(String task, Terminal terminal) implements Action {
        @Override public int tag() { return 3; }
    }

    public record Elect(String fingerprint) implements Action {
        @Override public int tag() { return 4; }
    }

    public sealed interface FrameRole permits Logical, Request, Winner {
        int tag();
        default long maximum() { return MAX_FRAME; }
    }

    public record Logical() implements FrameRole {
        @Override public int tag() { return 1; }
    }

    public record Request(Partition partition, String task) implements FrameRole {
        @Override public int tag() { return 2; }
    }

    public record Winner(Partition partition, String task) implements FrameRole {
        @Override public int tag() { return 3; }
        @Override public long maximum() { return MAX_WINNER_FRAME; }
    }

    public sealed interface FrameAction permits Reserve, Start, Ack, Verify {
        int tag();
        default boolean mayEnterIo() { return false; }
    }

    public record Reserve(ObjectTarget target) implements FrameAction {
        @Override public int tag() { return 5; }
    }

    public record Start() implements FrameAction {
        @Override public int tag() { return 6; }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record Ack(String originalStartSha256, ObjectRef revision) implements FrameAction {
        @Override public int tag() { return 7; }
    }

    public record Verify(String originalStartSha256, ObjectRef revision) implements FrameAction {
        @Override public int tag() { return 8; }
    }

    /** Same exact caller operation identity, original selected plan, and role-specific actor. */
    public static EncodedIntent task(Plan plan, String actorCertificate, Action action,
            ByteString operation, Instant deadline) {
        byte[] body = encode(out -> {
            out.writeByte(1);
            writePlan(out, plan);
            out.write(digestBytes(actorCertificate));
            out.writeByte(action.tag());
            if (action instanceof Issue issue) {
                var request = issue.body();
                if (!plan.owner().coordinator().anchor().executionId().equals(request.execution())
                        || !plan.commitment().equals(request.planSha256())
                        || !plan.partitions().contains(request.partition())) {
                    throw invalid();
                }
                writeIssue(out, request);
            } else if (action instanceof Finish finish) {
                text(out, finish.task(), MAX_TEXT);
                writeTerminal(out, finish.terminal());
            } else if (action instanceof Elect elect) {
                out.write(digestBytes(elect.fingerprint()));
            }
        });
        return SourcePublicationIntentCodec.command(COMMAND, operation, body, deadline);
    }

    /** Same original owner and private role-specific target; never an arbitrary URI. */
    public static EncodedIntent frame(Owner owner, FrameRole role, String actorCertificate,
            FrameAction action, ByteString operation, Instant deadline) {
        byte[] body = encode(out -> {
            out.writeByte(2);
            writeOwner(out, owner);
            out.writeByte(role.tag());
            if (role instanceof Request request) {
                writeRoleTask(out, request.partition(), request.task());
            } else if (role instanceof Winner winner) {
                writeRoleTask(out, winner.partition(), winner.task());
            }
            out.write(digestBytes(actorCertificate));
            out.writeByte(action.tag());
            if (action instanceof Reserve reserve) {
                out.write(ImmutableRootRefCodec.encodeTarget(reserve.target(), role.maximum()));
            } else if (action instanceof Ack ack) {
                writeFrameRevision(out, role, ack.originalStartSha256(), ack.revision());
            } else if (action instanceof Verify verify) {
                writeFrameRevision(out, role, verify.originalStartSha256(), verify.revision());
            }
        });
        return SourcePublicationIntentCodec.command(COMMAND, operation, body, deadline);
    }

    private static void writeOwner(DataOutputStream out, Owner owner) throws IOException {
        // The sole current task authority encodes explicit original Lance
        // ownership. Native SDK ownership is a separate typed variant, not
        // an alias of this SourceIdentity or an untagged compatibility path.
        out.writeByte(1);
        SourcePublicationIntentCodec.writeSourceSubject(out, owner.source(), owner.coordinator(), owner.principal());
        out.writeLong(owner.coordinator().anchor().fencingToken());
        out.writeLong(owner.coordinator().enrollmentRevision());
        out.writeLong(owner.baseHeadRevision());
        out.writeLong(owner.baseVersion());
        for (String digest : List.of(owner.coordinator().coordinatorCertificate(), owner.admissionSha256(),
                owner.authorizationSha256(), owner.schemaSha256())) {
            out.write(digestBytes(digest));
        }
    }

    private static void writePlan(DataOutputStream out, Plan plan) throws IOException {
        writeOwner(out, plan.owner());
        out.write(digestBytes(plan.logicalAllocationSha256()));
        ImmutableRootRefCodec.writeObject(out, plan.exactWriteBinding());
        out.writeShort(plan.partitions().size());
        for (Partition partition : plan.partitions()) {
            out.writeInt(partition.stage());
            out.writeInt(partition.partition());
        }
    }

    private static void writeIssue(DataOutputStream out, IssueBody task) throws IOException {
        text(out, task.execution(), MAX_TEXT);
        text(out, task.task(), MAX_TEXT);
        out.writeInt(task.partition().stage());
        out.writeInt(task.partition().partition());
        out.writeLong(task.deadlineEpochMs());
        for (String digest : List.of(task.planSha256(), task.admissionSealSha256(), task.attemptSha256(),
                task.issuedTaskSha256(), task.physicalInventorySha256())) {
            out.write(digestBytes(digest));
        }
        SourcePublicationIntentCodec.writeWorker(out, task.worker());
        ImmutableRootRefCodec.writeObject(out, task.exactRequest());
        out.writeByte(0); // A newly issued original task has no terminal result.
    }

    private static void writeTerminal(DataOutputStream out, Terminal terminal) throws IOException {
        out.writeLong(terminal.reportSequence());
        out.write(digestBytes(terminal.reportSha256()));
        ImmutableRootRefCodec.writeObject(out, terminal.winner());
        out.writeLong(terminal.rows());
        out.writeLong(terminal.bytes());
        out.writeInt(terminal.objects());
    }

    private static void writeRoleTask(DataOutputStream out, Partition partition, String task) throws IOException {
        out.writeInt(partition.stage());
        out.writeInt(partition.partition());
        text(out, task, MAX_TEXT);
    }

    private static void writeFrameRevision(DataOutputStream out, FrameRole role, String originalStartSha256,
            ObjectRef revision) throws IOException {
        out.write(digestBytes(originalStartSha256));
        revision.requireLimit(role.maximum());
        ImmutableRootRefCodec.writeObject(out, revision);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical original source task intent");
    }
}
