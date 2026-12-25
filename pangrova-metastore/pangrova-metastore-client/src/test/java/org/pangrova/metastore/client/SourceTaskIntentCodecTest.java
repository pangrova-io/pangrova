package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SourceTaskIntentCodecTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(20);
    private static final SourceTaskIntentCodec.Partition PARTITION = new SourceTaskIntentCodec.Partition(0, 1);
    private static final SourceTaskIntentCodec.Owner OWNER = owner();

    private record Vector(int bytes, String body, String intent) {}

    @Test
    void exactOriginalTaskAndFrameCommands() throws Exception {
        var plan = plan();
        assertThat(plan.commitment()).isEqualTo(
                "874b2146bc475f52d06d18cb7d26086c5f279559c75b0a16bd5dc8eb56a38316");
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
                new Vector(501, "49625849e853ab89ca3becf06acf58bcab9338e5d7a45137c99682a24193c81b",
                        "21020cbed28cd641d21ca04be0ade3b636f9bbbc644550648e9a92084b091d14"),
                new Vector(932, "976c262cf5245b643d17e36e75f2f505055cc7bf050be39cc5c1d8fed3e6b90b",
                        "ebad1f554990945dbf178912e935b755f05a5b36c490811949468a0b3cc84d60"),
                new Vector(659, "1fa324cfc850efa92aff225d125b41dfb061677378b7dec36aa32e12ae99aa1a",
                        "47705c0a07c1a4968b1cb17b01a3ad3e7c68764b491b68bc164efca665a6caad"),
                new Vector(533, "0219b00b475d14758461f44dab03ca332f1862a4f8a134d4ebd7a5e80e2eab67",
                        "f0b707e10e964c88419ad48a7af390ef889e9cad8b88423885f9a3a3917d8ced"),
                new Vector(470, "ebfbd7f3a13bfde6818b8cb9c26318e4667925b4d7d88c0c8c6ff3fc981c45ca",
                        "58b429d803ce9ca60a66d95e6607590d3b93a362dc9fe344ea1f4ebd618938c9"),
                new Vector(381, "968787054772e4d709876d7c7af63fa0da07d35c5859e7cc9d71e100b938999e",
                        "11e545ccdaa668dcb38e6c884af6d0007046c31ed9874cc5752cb900c862268a"),
                new Vector(506, "47ed38eca7242e8d9a3365e15a7b13abc064cee4774e474a35012c089d8905f0",
                        "bb4996ac0ceac029c65eade29a1f1d97e1999c6c43e2e5bda8b86798b17745b6"),
                new Vector(506, "e3980df00bef6a72babe1d862b500df29fa742c25bd644f23ed41515b006e413",
                        "1c638a2553a451bb2a9efec1b3ccf5f3dd9d8096b244804c554695d7c47ff17d"));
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
