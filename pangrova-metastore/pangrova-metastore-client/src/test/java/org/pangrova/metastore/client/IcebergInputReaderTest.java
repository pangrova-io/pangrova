package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSnapshot;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IcebergDatasetSnapshotSelection;
import org.pangrova.protocol.meta.v1.IcebergDatasetVersion;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;
import org.pangrova.protocol.meta.v1.IcebergInputSnapshot;
import org.pangrova.protocol.meta.v1.IcebergMetadataSelection;
import org.pangrova.protocol.meta.v1.IcebergReadColumn;
import org.pangrova.protocol.meta.v1.IcebergReadMember;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadIcebergInputRequest;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergInputReaderTest {
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex("ab".repeat(32)));
    private static final ExactObjectRevision FILE = new ExactObjectRevision(
            StorageType.S3, "44".repeat(32), "orders/v2.json", "v1", 250);
    private final Instant now = Instant.now();
    private final Instant deadline = now.plusSeconds(5);
    private final ReadIcebergInputRequest request = ReadIcebergInputRequest.newBuilder()
            .setRoute(MetaWireCodec.encodeRoute(new MetaRoute(new byte[]{1}, new byte[]{2},
                    ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1)))
            .setTenant("tenant").setPrincipal("alice").setAuthorizationRevision(4).setCatalog("lake")
            .setCatalogIncarnation("inc").setCatalogRevision(2).setSchema("sales").setTable("orders")
            .setSelect(IcebergMetadataSelection.getDefaultInstance()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
            .build();

    private IcebergInputObservation.Builder observation() {
        var value = IcebergInputObservation.newBuilder().setColumnTagRevision(0)
                .setSelection(request).setRoute(request.getRoute())
                .setObservedAt(MetaWireCodec.encodeInstant(now)).setObservationExpiresAt(MetaWireCodec.encodeInstant(deadline))
                .setApplied(RaftLogId.newBuilder().setIndex(5).setNodeId(1).setTerm(1))
                .setTableUuid(DIGEST.substring(0, 16)).setFormatVersion(2).setTableLocation("s3://bucket/orders")
                .setMetadataLocation("s3://bucket/orders/v2.json").setPreviousMetadataLocation("s3://bucket/orders/v1.json")
                .setSnapshot(IcebergInputSnapshot.newBuilder().setHeadRevision(3).setSnapshotId(21))
                .setCanonicalMetadataRef(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out ->
                        ImmutableRootRefCodec.writeObject(out, new ObjectRef(FILE, "ab".repeat(32))))))
                .setSignedMetadataSha256(DIGEST)
                .addColumns(IcebergReadColumn.newBuilder().setFieldId(1).setName("id").setReadable(true))
                .addColumns(IcebergReadColumn.newBuilder().setFieldId(3).setName("secret").setReadable(false));
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        return value;
    }

    private static TransferObject object(String key, String version) {
        return object(StorageType.S3, key, version);
    }

    private static TransferObject object(StorageType provider, String key, String version) {
        return new TransferObject(new ExactObjectRevision(provider, FILE.scopeSha256(), key, version, 250),
                "ab".repeat(32));
    }

    private static ByteString reference(TransferObject object) {
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(object::encodeTo));
    }

    private IcebergInputObservation.Builder signedRoster() {
        var metadata = object("orders/metadata/v2.json", "v1");
        var members = List.of(new ReadMember(ReadMemberKind.DATA, object("orders/data/a.parquet", "data")),
                new ReadMember(ReadMemberKind.MANIFEST_LIST, object("orders/metadata/list.avro", "list")),
                new ReadMember(ReadMemberKind.MANIFEST, object("orders/metadata/part.avro", "manifest")));
        var snapshot = new ReadSnapshot(3, "s3://bucket/orders/metadata/v2.json", 21, metadata, members);
        var uuid = UUID.fromString("abababab-abab-abab-abab-abababababab");
        var value = observation().setMetadataLocation(snapshot.metadataLocation())
                .setCanonicalMetadataRef(reference(metadata))
                .setSignedRosterSha256(IcebergReadRoster.digest(uuid, snapshot));
        for (var member : members) {
            value.addMembers(IcebergReadMember.newBuilder().setRoleValue(member.kind().tag)
                    .setCanonicalRef(reference(member.object())));
        }
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        return value;
    }

    @Test
    void datasetReadRequiresItsOwnLeaseAndExactNativeEvidence() throws Exception {
        var value = observation().clearSignedMetadataSha256();
        value.getColumnsBuilder(1).setReadable(true);
        var scope = IcebergDatasetSnapshotSelection.newBuilder()
                .setDataset(IcebergDatasetVersion.newBuilder().setTenant("tenant").setCatalog("lake")
                        .setSchema("sales").setName("training").setVersion(7))
                .setSourceHoldSha256(DIGEST).setReadLeaseIdentitySha256(DIGEST)
                .setDatasetManifestSha256(DIGEST).setOriginalReadId("query-7").setAcceptanceSha256(DIGEST);
        var pinned = request.toBuilder().setTableUuid(value.getTableUuid()).setSnapshot(value.getSnapshot())
                .setDatasetSnapshot(scope).build();
        var proof = nativeProof(request.getRoute().getScopeId(), "56".repeat(32));
        var hash = java.security.MessageDigest.getInstance("SHA-256");
        hash.update("PANGROVA-META-NATIVE-FORMAT-MEMBERSHIP-V1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        value.setSelection(pinned).setNativeMembershipEvidence(proof)
                .setMembershipSha256(ByteString.copyFrom(hash.digest(proof.toByteArray())));
        var selected = IcebergInputReader.decode(pinned, value.build(), deadline);
        assertEquals(3, selected.nativeEvidence().orElseThrow().originalMemberCount());
        assertTrue(!selected.supportsCdcAppend(now));
        var changedLease = pinned.toBuilder().setDatasetSnapshot(scope.setReadLeaseIdentitySha256(
                ByteString.copyFrom(new byte[32]))).build();
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(changedLease, value.build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(pinned,
                value.clone().setRowFilter("id > 0").build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(pinned,
                value.clone().clearNativeMembershipEvidence().build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(pinned,
                value.clone().setMembershipSha256(DIGEST).build(), deadline));
    }

    static ByteString nativeProof(ByteString scope, String stableTable) {
        var nativeOwner = new ImmutableRootRef.ManagedFormatOwner(
                new ImmutableRootRef.ScopeId(scope.toByteArray()),
                ImmutableRootRef.NativeFormat.ICEBERG, stableTable);
        var proofScope = "45".repeat(32);
        var policy = "11".repeat(32);
        var accepted = "23".repeat(32);
        var signed = new ObjectRef(new ExactObjectRevision(StorageType.S3, proofScope,
                "proof/native-policy/" + policy + ".bin", "policy", 72), "22".repeat(32));
        var membership = new ObjectRef(new ExactObjectRevision(StorageType.S3, proofScope,
                "proof/native-membership/" + nativeOwner.stableTableSha256() + "/" + accepted + ".bin",
                "membership", 320), "33".repeat(32));
        var root = new ImmutableRootRef(ImmutableRootRef.RootType.NATIVE_FORMAT_MEMBERSHIP,
                nativeOwner, 1, 1, "78".repeat(32), membership, 3, ImmutableRootRef.MANAGED_NATIVE_FEATURES,
                accepted, Optional.empty());
        var encoded = ImmutableRootRefCodec.encode(root,
                new ImmutableRootRef.Limits(1024, 3, ImmutableRootRef.MANAGED_NATIVE_FEATURES));
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            out.writeUTF("s3://archive/proof");
            out.write(HexFormat.of().parseHex(proofScope));
            DIGEST.writeTo(out);
            out.write(HexFormat.of().parseHex(policy));
            ImmutableRootRefCodec.writeObject(out, signed);
            out.writeShort(encoded.length);
            out.write(encoded);
            DIGEST.writeTo(out);
            DIGEST.writeTo(out);
        }));
    }

    @Test
    void cdcRequiresALiveUnrestrictedSignedRosterBeforeChargingTheWindow() {
        var roster = signedRoster();
        assertTrue(!IcebergInputReader.decode(request, roster.build(), deadline).supportsCdcAppend(now));
        roster.getColumnsBuilder(1).setReadable(true);
        var parent = IcebergInputReader.decode(request, roster.build(), deadline);
        assertTrue(parent.supportsCdcAppend(now));
        assertTrue(!parent.supportsCdcAppend(deadline));
        roster.setRowFilter("id > 1");
        assertTrue(!IcebergInputReader.decode(request, roster.build(), deadline).supportsCdcAppend(now));
    }

    @Test
    void signedMembersStaySeparateFromNativeProofsAndRejectMissingOrReplacedVersions() {
        var value = signedRoster();
        var input = IcebergInputReader.decode(request, value.build(), deadline);
        assertTrue(input.membershipSha256().isEmpty());
        assertTrue(input.signedRosterSha256().isPresent());
        assertEquals(3, input.members().size());
        assertEquals(ReadMemberKind.DATA, input.members().get(0).kind());
        assertEquals("data", input.members().get(0).object().versionId());
        rejectRoster(v -> v.setMembershipSha256(DIGEST));
        rejectRoster(v -> v.setTableLocation("s3://bucket/other"));
        rejectRoster(v -> v.setMetadataLocation("s3://bucket/orders/metadata/nested/metadata/v2.json"));
        rejectRoster(v -> v.clearMembers());
        rejectRoster(v -> v.clearSignedRosterSha256());
        rejectRoster(v -> v.clearSignedRosterSha256().clearMembers());
        rejectRoster(v -> v.setSignedRosterSha256(DIGEST));
        rejectRoster(v -> v.removeMembers(0));
        rejectRoster(v -> v.getMembersBuilder(0).setRoleValue(0));
        rejectRoster(v -> v.getMembersBuilder(0).setRoleValue(7));
        rejectRoster(v -> v.getMembersBuilder(0).setRole(IcebergReadMember.Role.DELETE));
        rejectRoster(v -> v.getMembersBuilder(0).setCanonicalRef(reference(object("orders/data/a.parquet", "old"))));
        rejectRoster(v -> v.getMembersBuilder(0).setCanonicalRef(v.getMembers(1).getCanonicalRef()));
        rejectRoster(v -> v.getMembersBuilder(0).clearCanonicalRef());
    }

    private void rejectRoster(Consumer<IcebergInputObservation.Builder> change) {
        var value = signedRoster();
        var pinned = request.toBuilder().setSnapshot(value.getSnapshot()).build();
        change.accept(value);
        if (value.hasSignedRosterSha256()) {
            value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        }
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> IcebergInputReader.decode(request, value.build(), deadline)).getStatus().getCode());
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> IcebergInputReader.decode(pinned, value.setSelection(pinned).build(), deadline))
                .getStatus().getCode());
    }

    @Test
    void ordinaryFirstWriteUsesAnExplicitUnfilteredOperatorRecordAndCannotGrantRowReads() {
        var subject = new SourceBootstrapCodec.ReadSubject("reader", 3, List.of("auditor"));
        var id = new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.empty());
        var row = SourceBootstrapCodec.aclOrdinaryFirstWrite("tenant", "lake", "raw", "events",
                "d1", 1, subject, List.of(id));
        assertEquals("80ec3cc95f11bd0f148ffc9ca26f1da6550c0fd240b9d5081f16efb6bb220966",
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(row.value()));
        SourceBootstrapCodec.rosterSummary(List.of(row));
        var other = SourceBootstrapCodec.aclOrdinaryFirstWrite("tenant", "lake", "raw", "other", "d1", 1,
                subject, List.of(id));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(
                List.of(new SourceBootstrapCodec.Row(other.relativeKey(), row.value(), 1, false))));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclOrdinaryFirstWrite("tenant",
                "lake", "raw", "events", "d1", 1, subject,
                List.of(new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.of("mask(id)")))));
    }

    @Test
    void ordinaryReadGrantHasItsOwnOperatorKeyAndCannotBeDerivedFromTheFirstAppend() {
        var subject = new SourceBootstrapCodec.ReadSubject("reader", 3, List.of("auditor"));
        var id = new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.empty());
        var read = SourceBootstrapCodec.aclOrdinaryRead("tenant", "lake", "raw", "events",
                "d1", 1, subject, List.of(id));
        var write = SourceBootstrapCodec.aclOrdinaryFirstWrite("tenant", "lake", "raw", "events",
                "d1", 1, subject, List.of(id));
        assertEquals("7031c48d2651abec1ac1e7fd7e8481ac6a123c3a7f81d4fbbc1696acbe7fcc81",
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(read.value()));
        assertEquals(2, SourceBootstrapCodec.rosterSummary(List.of(write, read)).records());
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(
                new SourceBootstrapCodec.Row(read.relativeKey(), write.value(), 1, false))));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(List.of(
                new SourceBootstrapCodec.Row(write.relativeKey(), read.value(), 1, false))));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclOrdinaryRead(
                "tenant", "lake", "raw", "events", "d1", 1, subject, List.of(
                        new SourceBootstrapCodec.ReadColumn(1, "id", false, Optional.empty()))));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclOrdinaryRead(
                "tenant", "lake", "raw", "events", "d1", 1, subject, List.of(
                        new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.of("mask(id)")))));
    }

    @Test
    void generatedWritePolicyIsBoundToTheSubjectAndExactName() {
        var owner = new SourceBootstrapCodec.ReadSubject("reader", 3, List.of("auditor"));
        var column = new SourceBootstrapCodec.ReadColumn(1, "id", true, Optional.empty());
        var row = SourceBootstrapCodec.aclGeneratedWrite("tenant", "lake", "raw", "events", "d1", 1,
                "06".repeat(32), owner, Optional.empty(), List.of(column));
        assertEquals(1, SourceBootstrapCodec.rosterSummary(List.of(row)).records());
        assertEquals("e8d756a8f27084a530eb18ccafc04c1b38f3020f3bf133caa0e0af0918304de3",
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(row.value()));
        var other = SourceBootstrapCodec.aclGeneratedWrite("tenant", "lake", "raw", "other", "d1", 1,
                "06".repeat(32), owner, Optional.empty(), List.of(column));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.rosterSummary(
                List.of(new SourceBootstrapCodec.Row(other.relativeKey(), row.value(), 1, false))));
        assertThrows(IllegalArgumentException.class, () -> SourceBootstrapCodec.aclGeneratedWrite(
                "tenant", "lake", "raw", "events", "d1", 1, "06".repeat(32), owner,
                Optional.empty(), List.of(column, column)));
    }

    @Test
    void onlyExplicitWritesCanReceiveAnEmptyGeneratedParent() {
        var write = request.toBuilder().setWrite(IcebergMetadataSelection.getDefaultInstance()).build();
        var value = observation().setSelection(write).setGeneratedWriteSha256(DIGEST)
                .setMetadataLocation("s3://bucket/orders/metadata/initial.metadata.json")
                .setCanonicalMetadataRef(reference(object("orders/metadata/initial.metadata.json", "v1")))
                .clearPreviousMetadataLocation();
        value.getSnapshotBuilder().clearSnapshotId().setHeadRevision(1);
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write, value.build(), deadline));
        value.getColumnsBuilder(1).setReadable(true);
        var parent = IcebergInputReader.decode(write, value.build(), deadline);
        assertEquals(-1, parent.snapshot().snapshotId());
        assertTrue(!parent.snapshot().wire().hasSnapshotId());
        assertTrue(parent.members().isEmpty());
        assertTrue(parent.signedRosterSha256().isEmpty());
        assertEquals(Optional.of("ab".repeat(32)), parent.writeProof());
        assertTrue(!parent.supportsCdcAppend(now));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(request,
                value.clone().setSelection(request).build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write,
                value.clone().setRowFilter("id > 1").build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write,
                value.clone().setSignedRosterSha256(DIGEST).build(), deadline));
        value.getSnapshotBuilder().setSnapshotId(0);
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write, value.build(), deadline));
    }

    @Test
    void generatedOssWriteRequiresTheSameProviderBucketAndMetadataKey() {
        var write = request.toBuilder().setWrite(IcebergMetadataSelection.getDefaultInstance()).build();
        var key = "orders/metadata/initial.metadata.json";
        var value = observation().setSelection(write).setGeneratedWriteSha256(DIGEST)
                .setTableLocation("oss://bucket/orders").setMetadataLocation("oss://bucket/" + key)
                .setCanonicalMetadataRef(reference(object(StorageType.OSS, key, "v1")))
                .clearPreviousMetadataLocation();
        value.getSnapshotBuilder().clearSnapshotId().setHeadRevision(1);
        value.getColumnsBuilder(1).setReadable(true);
        var parent = IcebergInputReader.decode(write, value.build(), deadline);
        assertEquals(StorageType.OSS, parent.metadata().provider());
        assertEquals(-1, parent.snapshot().snapshotId());
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write,
                value.clone().setCanonicalMetadataRef(reference(object(StorageType.S3, key, "v1"))).build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write,
                value.clone().setMetadataLocation("oss://sibling/" + key).build(), deadline));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(write,
                value.clone().setMetadataLocation("oss://bucket/orders/metadata/other.json").build(), deadline));
    }

    @Test
    void signedOssRosterCannotImportAnS3MemberWithTheSameKeyAndScopeString() {
        String key = "orders/metadata/v2.json";
        var primary = object(StorageType.OSS, key, "initial");
        var list = new ReadMember(ReadMemberKind.MANIFEST_LIST, object(StorageType.OSS, "orders/metadata/a.avro", "l"));
        var manifest = new ReadMember(ReadMemberKind.MANIFEST, object(StorageType.OSS, "orders/metadata/b.avro", "m"));
        var data = new ReadMember(ReadMemberKind.DATA, object(StorageType.OSS, "orders/data/a.parquet", "d"));
        var snapshot = new ReadSnapshot(3, "oss://bucket/" + key, 21, primary, List.of(data, list, manifest));
        assertEquals(StorageType.OSS, snapshot.members().get(0).object().revision().provider());
        var substituted = new ReadMember(ReadMemberKind.DATA, object(StorageType.S3, "orders/data/a.parquet", "d"));
        assertThrows(IllegalArgumentException.class, () -> new ReadSnapshot(3, "oss://bucket/" + key,
                21, primary, List.of(substituted, list, manifest)));
    }

    @Test
    void distinguishesMetadataFromNativeMembership() {
        var message = observation().setRowFilter("id > 0");
        var input = IcebergInputReader.decode(request, message.build(), deadline);
        assertEquals(FILE, input.metadata());
        assertEquals(Optional.of("id > 0"), input.rowFilter());
        assertEquals(2, input.columns().size());
        assertTrue(input.membershipSha256().isEmpty());
        var nativeInput = IcebergInputReader.decode(request, message.setMembershipSha256(DIGEST).build(), deadline);
        assertEquals(Optional.of("ab".repeat(32)), nativeInput.membershipSha256());
    }

    @Test
    void rejectsChangedCutOrPointer() {
        reject(v -> v.clearApplied());
        reject(v -> v.getSelectionBuilder().setPrincipal("bob"));
        reject(v -> v.setObservationExpiresAt(MetaWireCodec.encodeInstant(now)));
        reject(v -> v.setTableUuid(ByteString.copyFrom(new byte[16])));
        reject(v -> v.getSnapshotBuilder().setSnapshotId(22));
        reject(v -> v.setMetadataLocation("s3://bucket/orders/other.json"));
        reject(v -> v.clearPreviousMetadataLocation());
        reject(v -> v.clearProvenance());
        reject(v -> v.setSignedMetadataSha256(ByteString.copyFrom(new byte[32])));
        reject(v -> v.setMembershipSha256(ByteString.EMPTY));
    }

    @Test
    void rejectsAmbiguousColumnPolicies() {
        reject(v -> v.clearColumns());
        reject(v -> v.getColumnsBuilder(0).clearReadable());
        reject(v -> v.getColumnsBuilder(1).setName("ID"));
        reject(v -> v.getColumnsBuilder(1).setFieldId(1));
        reject(v -> v.getColumnsBuilder(1).setMask("0"));
        reject(v -> v.setRowFilter(""));
    }

    private void reject(Consumer<IcebergInputObservation.Builder> change) {
        var value = observation();
        change.accept(value);
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> IcebergInputReader.decode(request, value.build(), deadline)).getStatus().getCode());
    }

    @Test
    void columnTagsArePartOfTheSignedFieldSelection() {
        var value = observation().setColumnTagRevision(1);
        var field = value.getColumnsBuilder(0);
        var tag = org.pangrova.protocol.meta.v1.ManagedIcebergProperty.newBuilder()
                .setKey("pii_type").setValue("PII_EMAIL").build();
        field.addColumnTags(tag);
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(request, value.build(), deadline));
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        var input = IcebergInputReader.decode(request, value.build(), deadline);
        assertEquals(1, input.tagRevision());
        assertTrue(input.columns().get(0).requiresMask());
        assertEquals("PII_EMAIL", input.columns().get(0).tags().get("pii_type"));
        field.addColumnTags(tag);
        value.setColumnTagRevision(2);
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(request, value.build(), deadline));
        field.clearColumnTags();
        value.clearColumnTagRevision();
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        assertThrows(StatusRuntimeException.class, () -> IcebergInputReader.decode(request, value.build(), deadline));
    }
}
