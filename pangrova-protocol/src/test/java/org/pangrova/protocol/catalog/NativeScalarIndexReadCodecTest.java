package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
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
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanResult;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

class NativeScalarIndexReadCodecTest {
    @Test
    void privateCodecRetainsOriginalManifestIndexMembersAndTypedQueryIdentity() {
        checkSingleRead("s3://bucket/db/t", NativeScalarIndexReadProfile.SINGLE);
    }

    @Test
    void ossSingleReadRetainsOnlyItsOwnProviderAndExactSegment() {
        checkSingleRead("oss://bucket/db/t", NativeScalarIndexReadProfile.OSS_SINGLE);
    }

    private static void checkSingleRead(String root, NativeScalarIndexReadProfile single) {
        String route = Sha256Digests.sha256Hex("route");
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        byte[] manifestHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest"));
        byte[] schemaHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema"));
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        boolean oss = single == NativeScalarIndexReadProfile.OSS_SINGLE;
        if (oss) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> new AcceptedSourceSnapshot(
                    deployment, "tenant", "table", 1, root, 3, manifestPath, manifestHash, schemaHash,
                    8, "V2", intent, 1, route)).isInstanceOf(IllegalArgumentException.class);
        }
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, root, 3,
                manifestPath, manifestHash, schemaHash, 8, "V2", intent, oss ? deployment.revision() : 1, route);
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
        var request = NativeScalarIndexReadCodec.plan(snapshot, catalog, 7, List.of("key", "payload"),
                new NativeDatasetReadReceiptPort.ReadPlanningLimits(System.currentTimeMillis() + 30_000, 65_536),
                authority, single);
        assertThat(request.hasMaxIndexContributors()).isFalse();
        assertThat(request.getManifestOnly().getObjectsCount()).isZero();
        assertThat(request.getMetadataBudgetBytes()).isEqualTo(65_536);
        var standard = NativeScalarIndexReadCodec.plan(snapshot, catalog, 7, List.of("key", "payload"),
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority, single);
        assertThat(standard.getMetadataBudgetBytes()).isEqualTo(8L << 20);
        var excessive = standard.toBuilder().setMetadataBudgetBytes((8L << 20) + 1).build();
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeScalarIndexReadCodec.requirePlan(excessive, catalog, single))
                .isInstanceOf(IllegalArgumentException.class);
        var plan = LanceScalarIndexReadPlanResult.newBuilder().setAcceptedSnapshot(request.getAcceptedSnapshot())
                .setFieldId(7).setFieldName("key").setSegmentUuid(ByteString.copyFrom(new byte[16]))
                .setPhysicalRows(514).addAllPhysicalProjection(request.getPhysicalProjectionList()).setSdkJoined(true)
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("_indices/segment/index.lance")
                        .setExpectedSizeBytes(index.revision().sizeBytes()))
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/part-a.lance")
                        .setExpectedSizeBytes(data.revision().sizeBytes())).build();
        var selection = NativeScalarIndexReadCodec.bind(request, plan, -42, authority, single);
        var contributor = ByteString.copyFromUtf8("contributor-0001");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeScalarIndexReadCodec.requirePlan(
                request.toBuilder().setMaxIndexContributors(2).build(), catalog, single))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeScalarIndexReadCodec.bind(
                request, plan.toBuilder().addContributorUuids(contributor).build(), -42, authority, single))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeScalarIndexReadCodec.requireSelection(
                selection.toBuilder().addContributorUuids(contributor).build(), catalog, single))
                .isInstanceOf(IllegalArgumentException.class);
        var actual = NativeScalarIndexReadCodec.requireSelection(selection, catalog, single);
        assertThat(actual.manifest()).isEqualTo(manifest);
        assertThat(actual.objects()).containsExactly(index, data);
        assertThat(actual.completeMembershipSha256()).isEqualTo(seal);
        var query = query(-42);
        var split = NativeScalarIndexReadCodec.split("lake.data.table", selection, query, single);
        assertThat(DataSplitProtoCodec.requireStableSplitId(split)).hasSize(64);
        assertThat(split.getDataObjectId()).startsWith("table:3:scalar:");
        assertThat(split.getFileDetail().getLanceScalarIndex()).isEqualTo(selection);
        assertThat(split.getFileDetail().hasScanPartition()).isFalse();

        if (single == NativeScalarIndexReadProfile.OSS_SINGLE) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    NativeScalarIndexReadCodec.requireSelection(selection, catalog))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeScalarIndexReadCodec.plan(
                    snapshot, catalog, 7, List.of("key", "payload"),
                    NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority,
                    NativeScalarIndexReadProfile.EXACT_TWO)).isInstanceOf(IllegalArgumentException.class);
            return;
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeScalarIndexReadCodec.requireSelection(
                selection, catalog, NativeScalarIndexReadProfile.OSS_SINGLE))
                .isInstanceOf(IllegalArgumentException.class);
        var profile = NativeScalarIndexReadProfile.EXACT_TWO;
        var multiRequest = NativeScalarIndexReadCodec.plan(snapshot, catalog, 7, List.of("key", "payload"),
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority, profile);
        assertThat(multiRequest.getMaxIndexContributors()).isEqualTo(2);
        var first = ByteString.copyFromUtf8("contributor-0001");
        var second = ByteString.copyFromUtf8("contributor-0002");
        var joined = plan.toBuilder().clearSegmentUuid().addContributorUuids(first).addContributorUuids(second).build();
        var multi = NativeScalarIndexReadCodec.bind(multiRequest, joined, -42, authority, profile);
        var multiSplit = NativeScalarIndexReadCodec.split("lake.data.table", multi, query, profile);
        assertThat(multiSplit.getFileDetail().getLanceScalarIndex().getContributorUuidsList())
                .containsExactly(first, second);
        assertThat(multiSplit.getDataObjectId()).isNotEqualTo(split.getDataObjectId());
        assertThat(NativeScalarIndexReadCodec.requireSelection(multi, catalog, profile).objects())
                .containsExactly(index, data);
        for (var mismatch : List.of(plan,
                joined.toBuilder().setSegmentUuid(first).build(),
                joined.toBuilder().setContributorUuids(1, first).build(),
                joined.toBuilder().setContributorUuids(0, second).setContributorUuids(1, first).build())) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    NativeScalarIndexReadCodec.bind(multiRequest, mismatch, -42, authority, profile))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        var triple = NativeScalarIndexReadProfile.EXACT_THREE;
        var threeRequest = NativeScalarIndexReadCodec.plan(snapshot, catalog, 7, List.of("key", "payload"),
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority, triple);
        assertThat(threeRequest.getMaxIndexContributors()).isEqualTo(3);
        var third = ByteString.copyFromUtf8("contributor-0003");
        var threeResult = joined.toBuilder().addContributorUuids(third).build();
        var selection3 = NativeScalarIndexReadCodec.bind(threeRequest, threeResult, -42, authority, triple);
        assertThat(NativeScalarIndexReadCodec.split("lake.data.table", selection3, query, triple)
                .getFileDetail().getLanceScalarIndex().getContributorUuidsList())
                .containsExactly(first, second, third);
        for (var mismatch : List.of(joined, threeResult.toBuilder().setContributorUuids(2, second).build(),
                threeResult.toBuilder().setContributorUuids(2, first).build())) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    NativeScalarIndexReadCodec.bind(threeRequest, mismatch, -42, authority, triple))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeScalarIndexReadCodec.requireSelection(selection3, catalog, profile))
                .isInstanceOf(IllegalArgumentException.class);

        var residualProfile = NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL;
        var residualRequest = NativeScalarIndexReadCodec.plan(snapshot, catalog, 7, List.of("key", "payload"),
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard(), authority, residualProfile);
        assertThat(residualRequest.getExactResidual()).isTrue();
        var coverage = ByteString.copyFrom(new byte[32]);
        var residualPlan = joined.toBuilder().setResidualCoverageSha256(coverage).build();
        var residual = NativeScalarIndexReadCodec.bind(residualRequest, residualPlan, -42, authority, residualProfile);
        assertThat(residual.getResidualCoverageSha256()).isEqualTo(coverage);
        assertThat(NativeScalarIndexReadCodec.split("lake.data.table", residual, query, residualProfile)
                .getDataObjectId()).isNotEqualTo(multiSplit.getDataObjectId());
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeScalarIndexReadCodec.requireSelection(residual, catalog, profile))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeScalarIndexReadCodec.bind(residualRequest, joined, -42, authority, residualProfile))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeScalarIndexReadCodec.bind(multiRequest, residualPlan, -42, authority, profile))
                .isInstanceOf(IllegalArgumentException.class);

        // Zero and negative typed signed values may be selected legitimately.
        var zero = NativeScalarIndexReadCodec.bind(request, plan, 0, authority);
        assertThat(NativeScalarIndexReadCodec.split("lake.data.table", zero, query(0))
                .getDataObjectId()).isNotEqualTo(split.getDataObjectId());
    }

    @org.junit.jupiter.api.Test
    void emittedPredicateUsesTheActualPhysicalFieldAndRejectsAmbiguousMappings() {
        var plan = query(2).toBuilder();
        var read = plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getFilterBuilder()
                .getInputBuilder().getReadBuilder();
        var emit = read.getCommonBuilder().getEmitBuilder().addOutputMapping(1);
        var selected = NativeScalarIndexReadCodec.inspectOriginalPredicate(plan.build(), "lake.data.table")
                .orElseThrow();
        assertThat(selected.fieldName()).isEqualTo("payload");
        assertThat(selected.projection()).containsExactly("payload");
        for (var mapping : List.of(List.<Integer>of(), List.of(0, 0), List.of(1, 0), List.of(2))) {
            emit.clearOutputMapping().addAllOutputMapping(mapping);
            assertThat(NativeScalarIndexReadCodec.inspectOriginalPredicate(plan.build(), "lake.data.table")).isEmpty();
        }
    }

    private static Plan query(long value) {
        var i64 = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var bool = Type.newBuilder().setBool(Type.Boolean.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = NamedStruct.newBuilder().addAllNames(List.of("key", "payload"))
                .setStruct(Type.Struct.newBuilder().addTypes(i64).addTypes(i64));
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "data", "table"))));
        var literal = Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value));
        var cond = Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder()
                .setFunctionReference(1).setOutputType(bool)
                .addArguments(FunctionArgument.newBuilder().setValue(SubstraitRelationLayout.rootFieldReference(0)))
                .addArguments(FunctionArgument.newBuilder().setValue(literal)));
        var filtered = Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(read).setCondition(cond));
        String namespace = FunctionBindingDeclarations.canonicalUrn(FunctionKind.FUNCTION_KIND_SCALAR,
                "comparison", "equal");
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn(namespace))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setExtensionUrnReference(1)
                                .setFunctionAnchor(1).setName("equal:i64_i64")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(filtered)
                        .addAllNames(List.of("key", "payload")))).build();
    }

    private static ExactReceipt receipt(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var provider = scope.tableRoot().startsWith("oss://") ? StorageType.OSS : StorageType.S3;
        var revision = new ExactObjectRevision(provider, scope.namespaceId(), "db/t/" + relative,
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
