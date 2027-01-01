package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SourceTaskIntentCodecTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(20);
    private static final Partition PARTITION = new Partition(0, 1);
    private static final SourceTaskIntentCodec.Owner OWNER = owner();

    private record Vector(int bytes, String body, String intent) {}

    @Test
    void exactOriginalTaskAndFrameCommands() throws Exception {
        var plan = plan();
        assertThat(plan.commitment()).isEqualTo(
                "b447f7aab5d8081f98d5989681af6f9aaaba4b100864becdfd9449ebafcbed32");
        var worker = new SourcePublicationIntentCodec.StageWorker("worker",
                UUID.fromString("10101010-1010-1010-1010-101010101010"),
                UUID.fromString("11111111-1111-1111-1111-111111111111"), 1, 2, "12".repeat(32), 3, 4);
        var request = ref("frames/request", "v2", 128, "1e");
        var issue = new SourceTaskIntentCodec.IssueBody("query", "task", PARTITION, plan.commitment(), worker,
                "1a".repeat(32), "1b".repeat(32), "1c".repeat(32), "1d".repeat(32), request, 19000);
        var terminal = new SourceTaskIntentCodec.Terminal(1, "1f".repeat(32), ref("frames/winner", "v3", 256, "20"),
                2, 128, 1);
        var role = new SourceTaskIntentCodec.Request(PARTITION, "task");
        var target = new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3, "18".repeat(32),
                "frames/request", 128), "1e".repeat(32));
        var actions = List.of(
                task(plan, "04", new SourceTaskIntentCodec.FreezePlan(), "freeze"),
                task(plan, "04", new SourceTaskIntentCodec.Issue(issue), "issue"),
                task(plan, "12", new SourceTaskIntentCodec.Finish("task", terminal), "finish"),
                task(plan, "04", new SourceTaskIntentCodec.Elect("05".repeat(32)), "elect"),
                frame(role, new SourceTaskIntentCodec.Reserve(target), "reserve"),
                frame(role, new SourceTaskIntentCodec.Start(), "start"),
                frame(role, new SourceTaskIntentCodec.Ack("21".repeat(32), request), "ack"),
                frame(role, new SourceTaskIntentCodec.Verify("21".repeat(32), request), "verify"));
        var vectors = List.of(
                new Vector(502, "4a8fbfd459e825e6cfcff9c007a7a46e8dc865732069f93fae27d09551d5423e",
                        "32dab915064e92f6881897b23dedfc9469cc032300ed8cd1606ff968ff779bb2"),
                new Vector(933, "e061296ee76af1ec628daca87802a3b5ae2aaeedaefb849b548d43281fbf2be5",
                        "23aec1a3570df1896485c6cd5f6da858cf6aaedf0b9adda46c930c7a883952a2"),
                new Vector(660, "45181a6ba10d7e44cb6c2743c7178ac1ac2a7c5fb926abac8c08197f8b39d805",
                        "81ed00e79d95668c3a9ae578a6c76bc2ca0e53c29965b2b2baee7fe75784255d"),
                new Vector(534, "36b549dbb1b704bbdc2ebf8eb1077a9d59c2f24f777a0516c64c10a17ca6a29d",
                        "9fa883239e2100f282073b77637649b0cf945c91b6dd5cec31e4ae9de9755fa6"),
                new Vector(471, "443d6618cefe95984ec1ddd5970a2e416246b1a3df21089c74bcc9c6fbbafeca",
                        "0f51a9dc22a04f9ae6ebf3a27c174a6f5b5346883944a1ae466f82b2bdba6297"),
                new Vector(382, "ccbb4623d413667593871088069fbcabdb0640b322a697a296fd971678782800",
                        "8ffd8fab5ae87ef15a0afeefc3952595ebaa19d63cb0edebca6d5b6df4df85bc"),
                new Vector(507, "8b166032ca80b1933074829360572607ffb332f506d5b69306f2aa3c77639f65",
                        "96ba830206bdb14fa716a7424446abfc742dcd568658966677d9a3f56dd537f1"),
                new Vector(507, "ed1d197865f958f7cff9cf1055b38bb080ade96ace879ef6bd63085df283adee",
                        "13212d9e0a1d518d4137c81c4bc373e605f3fc8ead8fe4a93d89fe7cbcd5089f"));
        for (int i = 0; i < vectors.size(); i++) {
            var action = actions.get(i);
            var expected = vectors.get(i);
            assertThat(action.discriminator()).isEqualTo(30);
            assertThat(action.canonicalOriginalBody().size()).isEqualTo(expected.bytes());
            assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(action.canonicalOriginalBody().toByteArray()))).isEqualTo(expected.body());
            assertThat(HexFormat.of().formatHex(action.intentSha256().toByteArray())).isEqualTo(expected.intent());
        }
    }

    @Test
    void winnerObjectCountHasItsOwnLimitEvenForOnePartition() {
        var winner = ref("frames/winner", "v3", 512, "23");
        String report = "24".repeat(32);
        assertThat(new SourceTaskIntentCodec.Terminal(1, report, winner, 256, 8192, 256).objects())
                .isEqualTo(256);
        assertThatThrownBy(() -> new SourceTaskIntentCodec.Terminal(1, report, winner, 257, 8192, 257))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ordinaryAdmissionCanOnlyAttestAnExactRetainedFilePlan() {
        var issuer = new SourceIssuerIntentCodec.Issuer(new SourceIssuerIntentCodec.Owner("tenant", "writer"),
                "36".repeat(32), 7);
        var query = new SourceIssuerIntentCodec.FreezeQuery(issuer, "query", new SourceIssuerIntentCodec.Ordinary(),
                "12".repeat(32), List.of());
        var start = Instant.ofEpochSecond(3);
        var end = Instant.ofEpochSecond(40);
        var authenticated = Instant.ofEpochSecond(2);
        var admission = new SourceIssuerIntentCodec.FrozenAdmission(query, start, end,
                SourceIssuerIntentCodec.admissionCommitment(query, start, end));
        var file = new SourceTaskIntentCodec.Owner(OWNER.source(), OWNER.coordinator(), OWNER.principal(),
                admission.admissionSha256(), OWNER.authorizationSha256(), OWNER.baseHeadRevision(), OWNER.baseVersion(),
                OWNER.schemaSha256(), java.util.Optional.empty(), java.util.Optional.of("20".repeat(32)));
        var plan = new SourceTaskIntentCodec.Plan(file, plan().logicalAllocationSha256(),
                plan().exactWriteBinding(), List.of(new Partition(0, 0)));
        var encoded = SourceIssuerIntentCodec.retainedFileSubject(issuer, admission, authenticated, DEADLINE, plan, DEADLINE);
        assertThat(encoded.canonicalOriginalBody().size()).isEqualTo(679);
        assertThat(SourceIssuerIntentCodec.subjectCommitment(encoded.canonicalOriginalBody().toByteArray()))
                .isEqualTo("c48e513919faf699bf589ee20752bcd7bc7583e0df2b730ecc1e89cb8b9b6bf7");
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subject(issuer, admission, authenticated, DEADLINE,
                plan.commitment(), DEADLINE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.retainedFileSubject(issuer, admission, authenticated,
                DEADLINE, plan(), DEADLINE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void filePlanBindsExactlyOneOriginalFileAndSingletonStage() {
        var original = plan();
        var file = new SourceTaskIntentCodec.Owner(OWNER.source(), OWNER.coordinator(), OWNER.principal(),
                OWNER.admissionSha256(), OWNER.authorizationSha256(), OWNER.baseHeadRevision(), OWNER.baseVersion(),
                OWNER.schemaSha256(), java.util.Optional.empty(), java.util.Optional.of("20".repeat(32)));
        var partitions = List.of(new Partition(0, 0));
        var selected = new SourceTaskIntentCodec.Plan(file, original.logicalAllocationSha256(),
                original.exactWriteBinding(), partitions);
        assertThat(selected.commitment()).isNotEqualTo(new SourceTaskIntentCodec.Plan(OWNER,
                original.logicalAllocationSha256(), original.exactWriteBinding(), partitions).commitment());
        assertThatThrownBy(() -> new SourceTaskIntentCodec.Plan(file, original.logicalAllocationSha256(),
                original.exactWriteBinding(), List.of(PARTITION))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SourceTaskIntentCodec.Owner(OWNER.source(), OWNER.coordinator(), OWNER.principal(),
                OWNER.admissionSha256(), OWNER.authorizationSha256(), OWNER.baseHeadRevision(), OWNER.baseVersion(),
                OWNER.schemaSha256(), java.util.Optional.of(new SourceTaskIntentCodec.RetainedMedia(
                        1, "21".repeat(32), "22".repeat(32))), file.retainedFileSha256()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsDuplicatePartitionAndForeignPlanBeforeEncoding() {
        var plan = plan();
        assertThatThrownBy(() -> new SourceTaskIntentCodec.Plan(OWNER, plan.logicalAllocationSha256(),
                plan.exactWriteBinding(), List.of(PARTITION, PARTITION))).isInstanceOf(IllegalArgumentException.class);
        var worker = new SourcePublicationIntentCodec.StageWorker("worker",
                UUID.fromString("10101010-1010-1010-1010-101010101010"),
                UUID.fromString("11111111-1111-1111-1111-111111111111"), 1, 2, "12".repeat(32), 3, 4);
        var issue = new SourceTaskIntentCodec.IssueBody("query", "task", PARTITION, "22".repeat(32), worker,
                "1a".repeat(32), "1b".repeat(32), "1c".repeat(32), "1d".repeat(32),
                ref("frames/request", "v2", 128, "1e"), 19000);
        assertThatThrownBy(() -> task(plan, "04", new SourceTaskIntentCodec.Issue(issue), "issue"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static SourceTaskIntentCodec.Plan plan() {
        return new SourceTaskIntentCodec.Plan(OWNER, "17".repeat(32), ref("frames/logical", "v1", 64, "19"),
                List.of(PARTITION));
    }

    private static SourceTaskIntentCodec.Owner owner() {
        var source = new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
        var coordinator = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)), "04".repeat(32), 6);
        return new SourceTaskIntentCodec.Owner(source, coordinator, "writer", "14".repeat(32), "15".repeat(32),
                8, 9, "16".repeat(32));
    }

    private static ObjectRef ref(String key, String version, long size, String sha) {
        return new ObjectRef(new ExactObjectRevision(StorageType.S3, "18".repeat(32), key, version, size),
                sha.repeat(32));
    }

    private static SourcePublicationIntentCodec.EncodedIntent task(SourceTaskIntentCodec.Plan plan, String actor,
            SourceTaskIntentCodec.Action action, String operation) {
        return SourceTaskIntentCodec.task(plan, actor.repeat(32), action, ByteString.copyFromUtf8(operation), DEADLINE);
    }

    private static SourcePublicationIntentCodec.EncodedIntent frame(SourceTaskIntentCodec.FrameRole role,
            SourceTaskIntentCodec.FrameAction action, String operation) {
        return SourceTaskIntentCodec.frame(OWNER, role, "04".repeat(32), action, ByteString.copyFromUtf8(operation),
                DEADLINE);
    }
}
