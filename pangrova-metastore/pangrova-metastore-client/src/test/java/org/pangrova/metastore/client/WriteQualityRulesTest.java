package org.pangrova.metastore.client;

import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.QualityRuleObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.WriteQualityRule;
import org.pangrova.protocol.meta.v1.WriteQualityRulesObservation;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WriteQualityRulesTest {
    private static final Scope SCOPE = new Scope("tenant", "alice", 7, "lake", "inc-lake", "sales", "orders",
            UUID.fromString("01234567-89ab-cdef-0123-456789abcdef"));
    private static final DdlOwner OWNER = new DdlOwner(new ExecutionAnchor("quality", "coord", "inc", 3,
            Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
    private static final WriteQualityRules.Original ORIGINAL = new WriteQualityRules.Original(
            OWNER, "21".repeat(32), SCOPE, 11, 3, "22".repeat(32));

    @Test
    void nativeAppendOwnerDoesNotResetPositiveParentRevisionToOne() throws java.io.IOException {
        var key="warehouse/orders/metadata/original.json";
        var revision=new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                "35".repeat(32),key,"v1",11);
        for (long head : new long[]{1,2,257}) {
            var write=new WriteQualityRules.Original(OWNER,ORIGINAL.acceptanceSha256(),SCOPE,11,head,ORIGINAL.commitFingerprint());
            byte[] actual=new OrdinaryIcebergAppendClient.Owner(write,"36".repeat(32),"37".repeat(32),
                    "s3://bucket/warehouse/orders","s3://bucket/"+key,new TransferObject(revision,"38".repeat(32))).body();
            byte[] prefix=SourceCatalogIntentCodec.encode(out->QualityRuleIntentCodec.writeScope(out,OWNER,ORIGINAL.acceptanceSha256(),SCOPE));
            var in=new java.io.DataInputStream(new java.io.ByteArrayInputStream(actual));
            org.junit.jupiter.api.Assertions.assertArrayEquals(prefix,in.readNBytes(prefix.length));
            assertEquals(11,in.readLong());
            assertEquals(head,in.readLong());
            org.junit.jupiter.api.Assertions.assertArrayEquals(java.util.HexFormat.of().parseHex(ORIGINAL.commitFingerprint()),in.readNBytes(32));
            assertEquals(write.statementSha256(),java.util.HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(
                    SourceCatalogIntentCodec.ascii("PANGROVA-META-WRITE-QUALITY-GATE-V17\0"),
                    java.util.Arrays.copyOf(actual,prefix.length+48))));
        }
    }

    @Test
    void writerStatementMatchesRustAndEmptyRosterStillRequiresRevision() {
        assertEquals("171ad321057cd24ab5af71d80170018d1eca5f0f74ff7e84d6520a79ad58ae5e",
                ORIGINAL.statementSha256());
        assertEquals(8, new WriteQualityRules.Permit(ORIGINAL, 8, Optional.empty()).ruleRevision());
        assertThrows(IllegalArgumentException.class,
                () -> new WriteQualityRules.Permit(ORIGINAL, -1, Optional.empty()));
        var proof = new WriteQualityRules.Proof("11".repeat(32), 1, "21".repeat(32), "31".repeat(32));
        assertThrows(IllegalArgumentException.class, () -> new WriteQualityRules.Permit(ORIGINAL, 0, Optional.of(proof)));
        assertThrows(IllegalArgumentException.class, () -> new WriteQualityRules.Measurement(2, 3));
    }

    @Test
    void requiresAnExactUnexpiredCompleteSelectionIncludingOtherOwners() {
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var deadline = now.plusSeconds(12);
        var request = ORIGINAL.request(ReadRoute.getDefaultInstance(), deadline);
        var page = WriteQualityRulesObservation.newBuilder().setSelection(request)
                .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(12))
                .setObservedAt(MetaWireCodec.encodeInstant(now))
                .setObservationExpiresAt(MetaWireCodec.encodeInstant(now.plusSeconds(3)))
                .setRuleRevision(7).addRows(row("alice", "a", 6)).addRows(row("bob", "z", 5));
        var roster = WriteQualityRules.decode(request, page.build(), deadline);
        assertEquals(List.of("alice", "bob"), roster.rules().stream().map(WriteQualityRules.Assignment::principal)
                .toList());
        for (var invalid : List.of(
                page.clone().setSelection(request.toBuilder().setExpectedHeadRevision(9)),
                page.clone().setRuleRevision(5), page.clone().setRuleRevision(13),
                page.clone().clearObservationExpiresAt(), page.clone().addRows(row("alice", "a", 6)),
                page.clone().addAllRows(java.util.Collections.nCopies(63, row("bob", "a", 5).build())))) {
            assertThrows(StatusRuntimeException.class, () -> WriteQualityRules.decode(request, invalid.build(), deadline));
        }
    }

    private static WriteQualityRule.Builder row(String owner, String name, long id) {
        return WriteQualityRule.newBuilder().setPrincipal(owner).setRule(QualityRuleObservation.newBuilder()
                .setRuleName(name).setRuleId(id).setExpression("id > 0")
                .setCreatedAt(MetaWireCodec.encodeInstant(Instant.ofEpochSecond(100))).setSeverity(2));
    }
}
