package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.Any;
import io.substrait.proto.AdvancedExtension;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.LanceOfficialIndexReadPlanResult;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceOfficialIndexQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceOfficialVectorL2Query;
import org.pangrova.protocol.v2.LanceOfficialBm25MatchQuery;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

class NativeOfficialIndexReadCodecTest {
    @Test
    void officialVectorReadKeepsOriginalTypedSemanticPlanAndExactReceipts() {
        verifyRanked(true);
    }

    @Test
    void officialFullTextReadKeepsOriginalTypedSemanticPlanAndExactReceipts() {
        verifyRanked(false);
    }

    private static void verifyRanked(boolean vector) {
        String route = Sha256Digests.sha256Hex("route");
        String root = "s3://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        byte[] manifestHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest"));
        byte[] schemaHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema"));
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, root, 3,
                manifestPath, manifestHash, schemaHash, 8, "V2", intent, 1, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("lance").setCatalogIncarnationId("catalog-incarnation")
                .setCatalogRevision(2).setConfigurationFingerprint(
                        ProtocolChecksums.sha256("catalog".getBytes(StandardCharsets.UTF_8))).build();
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var index = receipt(scope, "_indices/segment/index.lance", "index-v1", "index");
        var data = receipt(scope, "data/part-a.lance", "data-v1", "data");
        var members = List.of(index, data);
        var required = members.stream().map(member -> new Required(member.uri(), member.revision().sizeBytes()))
                .toList();
        String seal = CatalogObjectMembership.verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, members.size(), seal);
        var authority = new FixtureAuthority(snapshot, closure, scope, required, members);
        String field = vector ? "embedding" : "body";
        var specBuilder = LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID);
        var queryBuilder = LanceOfficialIndexQuery.newBuilder();
        if (vector) {
            specBuilder.setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(2));
            queryBuilder.setVector(LanceOfficialVectorL2Query.newBuilder().addAllValues(List.of(1.0f, 2.0f))
                    .setK(3));
        } else {
            specBuilder.setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                    LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15));
            queryBuilder.setText(LanceOfficialBm25MatchQuery.newBuilder().setText("orchid").setLimit(3));
        }
        var declared = LanceOfficialIndexReadIntent.newBuilder().setSourceId("lake.data.table").setFieldId(7)
                .setFieldName(field).setSpec(specBuilder).setQuery(queryBuilder)
                .addAllPhysicalProjection(List.of("id", field)).build();
        var query = query(declared, true);
        assertThat(NativeOfficialIndexReadCodec.declares(query)).isTrue();
        assertThat(NativeOfficialIndexReadCodec.inspect(query)).isEqualTo(declared);
        var resultColumns = NativeOfficialIndexReadCodec.resultColumnTypes(query, List.of());
        if (vector) {
            assertThat(resultColumns).singleElement().satisfies(column -> {
                assertThat(column.getColumnIndex()).isOne();
                assertThat(column.getLogicalType()).isEqualTo(org.pangrova.protocol.type.VectorLogicalType.create(
                        declared.getSpec().getVector().getDimensions(), "FLOAT32", false, false));
            });
            assertThat(NativeOfficialIndexReadCodec.resultColumnTypes(query, resultColumns)).isEqualTo(resultColumns);
        } else {
            assertThat(resultColumns).isEmpty();
        }
        assertThat(NativeOfficialIndexReadCodec.declares(query(declared, false))).isFalse();
        var request = NativeOfficialIndexReadCodec.plan(snapshot, catalog, declared,
                new NativeDatasetReadReceiptPort.ReadPlanningLimits(System.currentTimeMillis() + 30_000, 65_536),
                authority);
        assertThat(request.getManifestOnly().getObjectsCount()).isZero();
        assertThat(request.getMetadataBudgetBytes()).isEqualTo(65_536);
        var standard = NativeOfficialIndexReadCodec.plan(snapshot, catalog, declared,
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority);
        assertThat(standard.getMetadataBudgetBytes()).isEqualTo(8L << 20);
        var plan = LanceOfficialIndexReadPlanResult.newBuilder().setAcceptedSnapshot(request.getAcceptedSnapshot())
                .setFieldId(7).setFieldName(field).setSpec(declared.getSpec())
                .setIndexDetailsSha256(ByteString.copyFrom(new byte[32])).setSegmentUuid(ByteString.copyFrom(new byte[16]))
                .setPhysicalRows(514).addAllPhysicalProjection(request.getPhysicalProjectionList()).setSdkJoined(true)
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("_indices/segment/index.lance")
                        .setExpectedSizeBytes(index.revision().sizeBytes()))
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/part-a.lance")
                        .setExpectedSizeBytes(data.revision().sizeBytes())).build();
        var selection = NativeOfficialIndexReadCodec.bind(request, plan, declared, authority);
        var actual = NativeOfficialIndexReadCodec.requireSelection(selection, catalog);
        assertThat(actual.manifest()).isEqualTo(manifest);
        assertThat(actual.objects()).containsExactly(index, data);
        assertThat(actual.completeMembershipSha256()).isEqualTo(seal);
        var split = NativeOfficialIndexReadCodec.split("lake.data.table", selection, query);
        assertThat(DataSplitProtoCodec.requireStableSplitId(split)).hasSize(64);
        assertThat(split.getDataObjectId()).startsWith("table:3:official:");
        assertThat(split.getFileDetail().getLanceOfficialIndex()).isEqualTo(selection);
        assertThat(split.getFileDetail().hasScanPartition()).isFalse();
        assertThat(NativeOfficialIndexReadCodec.intent("lake.data.table", selection)).isEqualTo(declared);
    }

    private static Plan query(LanceOfficialIndexReadIntent intent, boolean semantic) {
        var i64 = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var score = Type.newBuilder().setFp32(Type.FP32.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var searched = intent.getSpec().hasVector()
                ? Type.newBuilder().setList(Type.List.newBuilder().setType(score)
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build()
                : Type.newBuilder().setString(Type.String.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var names = List.of("id", intent.getFieldName(), NativeOfficialIndexReadCodec.scoreColumn(intent.getSpec()));
        var schema = NamedStruct.newBuilder().addAllNames(names)
                .setStruct(Type.Struct.newBuilder().addTypes(i64).addTypes(searched).addTypes(score));
        var read = ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "data", "table")));
        if (semantic) read.setAdvancedExtension(AdvancedExtension.newBuilder().setEnhancement(Any.pack(intent)));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(Rel.newBuilder().setRead(read))
                        .addAllNames(names))).build();
    }

    private static ExactReceipt receipt(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var revision = new ExactObjectRevision(StorageType.S3, scope.namespaceId(), "db/t/" + relative,
                version, contents.getBytes(StandardCharsets.UTF_8).length);
        return new ExactReceipt(scope.tableRoot() + "/" + relative, revision, Sha256Digests.sha256Hex(contents));
    }

    /** Bounded test-only receipt inventory, not a production authority or qualification. */
    private record FixtureAuthority(AcceptedSourceSnapshot source, AcceptedSourceClosure closure,
            CatalogObjectMembership.Scope scope, List<Required> required, List<ExactReceipt> members)
            implements SourceExactClosureAuthority {
        @Override public SelectedMembers selectAcceptedExactMembers(AcceptedSourceSnapshot reference,
                List<Required> selected) {
            assertThat(SourceRetentionIdentity.from(reference)).isEqualTo(SourceRetentionIdentity.from(source));
            assertThat(selected.isEmpty() || selected.equals(required)).isTrue();
            var actual = selected.isEmpty() ? List.<ExactReceipt>of() : members;
            String digest = CatalogObjectMembership.verifyExact(scope, selected.iterator(), actual.iterator())
                    .digest(scope);
            return new SelectedMembers(closure, actual, digest);
        }
        @Override public Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference) {
            throw new UnsupportedOperationException();
        }
        @Override public void enrollExactClosure(SourcePublicationReservation reservation) {
            throw new UnsupportedOperationException();
        }
        @Override public void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
                SourcePrepareInvocation invocation, ExactReceipt manifest, long dataCount, String dataSha256,
                Iterator<Required> selected, Iterator<ExactReceipt> receipts) {
            throw new UnsupportedOperationException();
        }
        @Override public void visitAcceptedExactMembers(AcceptedSourceSnapshot reference, Consumer<ExactReceipt> visitor) {
            throw new UnsupportedOperationException();
        }
    }
}
