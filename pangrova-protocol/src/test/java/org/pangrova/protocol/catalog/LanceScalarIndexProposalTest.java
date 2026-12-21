package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceScalarIndexKind;
import org.pangrova.protocol.v2.LanceScalarIndexMemberFact;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexSdkSegment;
import org.pangrova.protocol.v2.LanceScalarIndexObserveRequest;
import org.pangrova.protocol.v2.LanceScalarIndexObserveResult;
import org.pangrova.protocol.v2.SecurityContext;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class LanceScalarIndexProposalTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);

    @Test
    void wireKindRoundTripsOnlyAdmittedSourceAlgorithms() {
        for (var kind : SourceScalarIndexKind.values()) {
            assertThat(LanceScalarIndexEvidence.sourceKind(LanceScalarIndexEvidence.wireKind(kind))).isEqualTo(kind);
        }
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.sourceKind(LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_UNSPECIFIED));
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.sourceKind(LanceScalarIndexKind.UNRECOGNIZED));
    }

    @Test
    void retainedExactSourceAndOriginalTypedMemberFactsShareOneDeterministicProposal() {
        verifyReservedPublication(StorageType.S3, ROOT);
    }

    @Test
    void ossReservedOutputsCannotBeAcknowledgedAsS3OrReopenedAsMultipleSegments() {
        verifyReservedPublication(StorageType.OSS, "oss://bucket/warehouse/table.lance");
    }

    private static void verifyScalarSchemaProof(SourceSnapshot source, AcceptedSourceClosure closure, byte[] schema) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("deployment").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(schema))).build();
        var worker = new LanceScalarIndexEvidence.Worker("observer",
                "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
        var identity = org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(worker.admissionDomainId()).setIncarnationId(worker.incarnationId()).build();
        var request = org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setDatasetUri(source.reference().datasetUri()).setVersion(source.reference().version())
                .setPhysicalSchemaSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(schema)))
                .setAcceptedSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encode(source.reference(), catalog))
                .setPageSize(1).setIncludeOriginalFields(true).setDeadlineEpochMs(1000)
                .setOriginalSchemaAuthorizationScope(ByteString.copyFromUtf8("opaque-security-scope"))
                .setOriginalOssSelectedOwner(org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner.newBuilder()
                        .setExecutionId("query").setControlEpoch(1).setWorkerId("observer").setWorker(identity)
                        .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId("owner").setOwnerIncarnation("incarnation").setFencingToken(1)));
        NativeRetainedManifestScan.attachQualifiedOssSelected(request, source.reference(), closure, 4096);
        var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS)
                .setPayload(com.google.protobuf.Any.pack(request.build())).build();
        try {
            var proof = LanceScalarIndexCommandProof.schema(command, worker);
            proof.requireClosure(closure);
            assertThat(org.pangrova.protocol.source.SourceSnapshotCodec.encode(proof.source(), catalog))
                    .isEqualTo(request.getAcceptedSnapshot());
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> LanceScalarIndexCommandProof.schema(command,
                    new LanceScalarIndexEvidence.Worker("other", worker.admissionDomainId(), worker.incarnationId())))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> LanceScalarIndexCommandProof.schema(
                    command.toBuilder().setPayload(com.google.protobuf.Any.pack(request.clone()
                            .setIncludeOriginalFields(false).build())).build(), worker))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> LanceScalarIndexCommandProof.schema(
                    command.toBuilder().setPayload(com.google.protobuf.Any.pack(request.clone()
                            .clearOriginalSchemaAuthorizationScope().build())).build(), worker))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> NativeRetainedManifestScan.requireQualifiedOssSelectedMode(
                    request.clone().setHasCursor(true).setAfterPartitionId(1).build()))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> proof.requireClosure(new AcceptedSourceClosure(
                    closure.publication(), receipt(source.reference().datasetUri(), StorageType.OSS,
                            source.reference().manifestRelativePath(), 17, "different-version"),
                    closure.dataObjects(), closure.dataMembershipSha256())))
                    .isInstanceOf(IllegalStateException.class);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new AssertionError(malformed);
        }
    }

    private static void verifyReservedPublication(StorageType provider, String root) {
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "docs"));
        byte[] schema = Sha256Digests.sha256().digest(new byte[] {17});
        var base = new SourceTableState(key, "table-id", root, 1, 5, 4, 32, schema, new byte[] {4, 5, 32});
        var target = new SourceTableState(key, "table-id", root, 1, 6, 5, 32, schema, new byte[] {5, 6, 32});
        var memberId = "b".repeat(64);
        var manifest = receipt(root, provider, "_pangrova/prepared/" + memberId + ".manifest",
                17, "version-manifest");
        var reference = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "deployment", 1),
                "tenant", base.tableId(), base.generation(), root, base.version(),
                "_pangrova/prepared/" + memberId + ".manifest", HexFormat.of().parseHex(manifest.sha256()),
                schema, manifest.revision().sizeBytes(), "V2", memberId, 1, SCOPE);
        var source = new SourceSnapshot(base, reference);
        var first = receipt(root, provider, "data/first.lance", 71, "version-first");
        var second = receipt(root, provider, "data/second.lance", 89, "version-second");
        var data = List.of(first, second);
        var scope = new CatalogObjectMembership.Scope(SCOPE, root);
        var required = data.stream().map(value ->
                new CatalogObjectMembership.Required(value.uri(), value.revision().sizeBytes())).iterator();
        var membership = CatalogObjectMembership.verifyExact(scope, required, data.iterator());
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), manifest, 2,
                membership.digest(scope));
        var budget = new LanceScalarIndexProposal.Budget(256, 512, 4, 4096);
        var proposal = new LanceScalarIndexProposal("query", "alice", source, target, closure, data,
                17, "id", "id_idx", SourceScalarIndexKind.BTREE, budget);
        var reopened = new LanceScalarIndexProposal("query", "alice", source, target, closure, List.of(second, first),
                17, "id", "id_idx", SourceScalarIndexKind.BTREE, budget);

        assertThat(reopened.kind()).isEqualTo(proposal.kind());
        assertThat(reopened.fingerprint()).isEqualTo(proposal.fingerprint());
        assertThat(reopened.indexId()).isEqualTo(proposal.indexId());
        assertThat(reopened.transactionId()).isEqualTo(proposal.transactionId()).isNotEqualTo(proposal.indexId());
        assertThat(proposal.reservation().baseSnapshot()).contains(reference);
        assertThat(proposal.reservation().fingerprint()).isEqualTo(proposal.fingerprint());

        // Pure DTO verification only; actual SDK stage, V192 provider receipts and CAS are separate authority.
        var members = List.of(new LanceScalarIndexCandidate.IndexMember(proposal.indexDirectory() + "/pages.lance",
                        61, "c".repeat(64)),
                new LanceScalarIndexCandidate.IndexMember(proposal.indexDirectory() + "/lookup.lance",
                        29, "d".repeat(64)));
        var candidate = new LanceScalarIndexCandidate(proposal, proposal.indexId(), proposal.transactionId(),
                17, base.rows(), ByteString.copyFromUtf8("official manifest fixture"),
                ByteString.copyFromUtf8("official transaction fixture"), members);
        var outputs = candidate.outputs();
        assertThat(outputs).extracting(LanceScalarIndexCandidate.Output::role).containsExactly(
                LanceIndexObjectRole.INDEX, LanceIndexObjectRole.INDEX,
                LanceIndexObjectRole.TRANSACTION, LanceIndexObjectRole.MANIFEST);
        assertThat(outputs.get(0).relativePath()).endsWith("lookup.lance");
        assertThat(outputs.get(1).relativePath()).endsWith("pages.lance");
        assertThat(outputs.get(2).relativePath()).isEqualTo(proposal.transactionRelativePath());
        assertThat(outputs.get(3).relativePath()).isEqualTo(proposal.reservation().manifestRelativePath());
        assertThat(candidate.metadataBytes(outputs.get(0))).isEmpty();
        assertThat(candidate.metadataBytes(outputs.get(2))).contains(candidate.transaction());
        assertThat(candidate.metadataBytes(outputs.get(3))).contains(candidate.manifest());
        assertThat(outputs.get(1).target().objectKey()).endsWith("/pages.lance");

        assertThat(outputs).allSatisfy(output -> assertThat(output.target().provider()).isEqualTo(provider));
        if (provider == StorageType.OSS) {
            verifyScalarSchemaProof(source, closure, schema);
            for (var output : outputs) {
                var targetObject = output.target();
                var foreign = new ExactObjectRevision(StorageType.S3, SCOPE, targetObject.objectKey(),
                        "original-version", targetObject.sizeBytes());
                assertThatIllegalArgumentException().isThrownBy(() -> output.verified(root, foreign, output.sha256()));
            }
            assertThatIllegalArgumentException().isThrownBy(() -> proposal.withSegmentCount(2));
            return;
        }

        var dual = new LanceScalarIndexProposal("query", "alice", source, target, closure, data,
                17, "id", "id_idx", SourceScalarIndexKind.BTREE, budget, 2);
        assertThat(dual.fingerprint()).isNotEqualTo(proposal.fingerprint());
        assertThat(proposal.withSegmentCount(2)).isEqualTo(dual);
        assertThat(dual.withSegmentCount(1)).isEqualTo(proposal);
        assertThat(proposal.withSegmentCount(1)).isSameAs(proposal);
        assertThat(proposal.forRecordedFingerprint(dual.fingerprint())).isEqualTo(dual);
        assertThat(dual.forRecordedFingerprint(proposal.fingerprint())).isEqualTo(proposal);
        assertThat(proposal.forRecordedFingerprint(proposal.fingerprint())).isSameAs(proposal);
        assertThatIllegalArgumentException().isThrownBy(() -> proposal.forRecordedFingerprint("1".repeat(64)));
        assertThat(dual.segmentIds()).contains(dual.indexId()).doesNotHaveDuplicates().hasSize(2);
        assertThat(dual.segmentDirectories()).isSorted();
        var configuration = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(schema)).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("deployment").setCatalogRevision(1)
                .setConfigurationFingerprint(configuration).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice").build();
        var lease = new LanceScalarIndexEvidence.Lease("owner", "owner-incarnation", 1, 1, 1);
        var worker = new LanceScalarIndexEvidence.Worker("worker",
                "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
        var singleRequest = LanceScalarIndexEvidence.request(proposal, catalog, security, lease, worker, 1);
        var dualRequest = LanceScalarIndexEvidence.request(dual, catalog, security, lease, worker, 1);
        assertThat(singleRequest.wire().getSecondSegmentUuid()).isEmpty();
        assertThat(dualRequest.wire().getSecondSegmentUuid()).isNotEmpty().isNotEqualTo(dual.indexId().toString());
        assertThat(LanceScalarIndexEvidence.reopenRequest(dual, dualRequest.bytes()).digest())
                .isEqualTo(dualRequest.digest());
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.reopenRequest(dual,
                        dualRequest.wire().toBuilder().clearSecondSegmentUuid().build().toByteArray()));
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.reopenRequest(proposal, dualRequest.bytes()));
        verifySdkPreparedRoundTrip(proposal, catalog, security, lease, worker);
        var covered = List.of(new LanceSdkScalarIndexRoster.Fragment(2, 10),
                new LanceSdkScalarIndexRoster.Fragment(4, 10));
        var partial = proposal.withSdkFragments(covered,
                java.util.Optional.of(new LanceSdkScalarIndexRoster.Fragment(8, 12)));
        var partialRequest = LanceScalarIndexEvidence.request(partial, catalog, security, lease, worker, 1);
        assertThat(partial.indexedRows()).isEqualTo(20);
        assertThat(partialRequest.wire().getExpectedRows()).isEqualTo(32);
        assertThat(partialRequest.wire().getSdkResidualFragment().getVisibleRows()).isEqualTo(12);
        assertThat(LanceScalarIndexEvidence.reopenProposal(proposal, partial.fingerprint(), partialRequest.bytes()))
                .isEqualTo(partial);
        assertThatIllegalArgumentException().isThrownBy(() -> LanceScalarIndexEvidence.reopenProposal(
                proposal, partial.fingerprint(), partialRequest.wire().toBuilder().clearSdkResidualFragment()
                        .build().toByteArray()));
        assertThatIllegalArgumentException().isThrownBy(() -> proposal.withSdkFragments(covered,
                java.util.Optional.of(new LanceSdkScalarIndexRoster.Fragment(4, 12))));
        var left = new LanceScalarIndexCandidate.IndexMember(
                dual.segmentDirectories().get(0) + "/pages.lance", 300, "c".repeat(64));
        var right = new LanceScalarIndexCandidate.IndexMember(
                dual.segmentDirectories().get(1) + "/pages.lance", 199, "d".repeat(64));
        assertThat(new LanceScalarIndexCandidate(dual, dual.indexId(), dual.transactionId(),
                17, base.rows(), candidate.manifest(), candidate.transaction(), List.of(right, left)).indexMembers())
                .containsExactly(left, right);
        assertThatIllegalArgumentException().isThrownBy(() ->
                new LanceScalarIndexCandidate(dual, dual.indexId(), dual.transactionId(), 17, base.rows(),
                        candidate.manifest(), candidate.transaction(), List.of(left)));
        var oversized = new LanceScalarIndexCandidate.IndexMember(right.relativePath(), 213, right.sha256());
        assertThatIllegalArgumentException().isThrownBy(() ->
                new LanceScalarIndexCandidate(dual, dual.indexId(), dual.transactionId(), 17, base.rows(),
                        candidate.manifest(), candidate.transaction(), List.of(left, oversized)));
        var observedManifest = receipt(dual.reservation().manifestRelativePath(), 170, "manifest-output");
        var observedTransaction = receipt(dual.transactionRelativePath(), 120, "transaction-output");
        var manifestWire = NativeDatasetReadReceiptCodec.encodeObject(ROOT, observedManifest);
        var transactionWire = NativeDatasetReadReceiptCodec.encodeObject(ROOT, observedTransaction);
        var observation = LanceScalarIndexObserveRequest.newBuilder().setOriginal(dualRequest.wire())
                .setPrepareResponseSha256(configuration).setManifest(manifestWire).setTransaction(transactionWire)
                .addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(ROOT,
                        receipt(left.relativePath(), left.bytes(), "first-output")))
                .addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(ROOT,
                        receipt(right.relativePath(), right.bytes(), "second-output"))).build();
        var observed = LanceScalarIndexObserveResult.newBuilder().setProposalFingerprint(dual.fingerprint())
                .setObserveRequestSha256(configuration.toBuilder()
                        .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(observation.toByteArray()))))
                .setPrepareResponseSha256(configuration)
                .setIndexUuid(dual.indexId().toString()).setTransactionUuid(dual.transactionId().toString())
                .setStableFieldId(17).setFieldName("id").setIndexName("id_idx").setKind(LanceScalarIndexKind
                        .LANCE_SCALAR_INDEX_KIND_BTREE)
                .setIndexedRows(base.rows()).setSdkJoined(true).setCompleteCoverage(true)
                .setManifestSha256(manifestWire.getContentSha256())
                .setTransactionSha256(transactionWire.getContentSha256())
                .addAllIndexMembers(observation.getIndexMembersList())
                .addAllOriginalDataMembers(dualRequest.wire().getExactReceipts().getObjectsList()).build();
        var accepted = new AcceptedSourceSnapshot(reference.deployment(), "tenant", base.tableId(),
                base.generation(), ROOT, target.version(), manifestWire.getRelativePath(),
                manifestWire.getContentSha256().getDigest().toByteArray(), schema,
                observedManifest.revision().sizeBytes(), "V2", dual.fingerprint(), 1, SCOPE);
        assertThat(LanceScalarIndexEvidence.acceptedSegments(accepted, 17, "id", observation.toByteArray(),
                observed.toByteArray())).containsExactlyElementsOf(dual.segmentIds());
        var exact = LanceScalarIndexEvidence.acceptedCompleteCoverage(accepted, 17, "id",
                observation.toByteArray(), observed.toByteArray());
        var originalMembers = List.of(receipt(left.relativePath(), left.bytes(), "first-output"),
                receipt(right.relativePath(), right.bytes(), "second-output")).stream()
                .sorted(java.util.Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri)).toList();
        assertThat(exact.indexMembers()).isEqualTo(originalMembers);
        exact.requireOriginalMembers(originalMembers);
        var originalMember = originalMembers.get(0);
        var revision = originalMember.revision();
        var anotherVersion = new CatalogObjectMembership.ExactReceipt(originalMember.uri(),
                new ExactObjectRevision(revision.provider(), revision.scopeSha256(), revision.objectKey(),
                        "another-version", revision.sizeBytes()), originalMember.sha256());
        org.assertj.core.api.Assertions.assertThatIllegalStateException().isThrownBy(() ->
                exact.requireOriginalMembers(List.of(anotherVersion, originalMembers.get(1))))
                .withMessageContaining("original observed versions");
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.acceptedSegments(accepted, 17, "id", observation.toByteArray(),
                        observed.toBuilder().removeIndexMembers(0).build().toByteArray()));
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.acceptedSegments(accepted, 18, "id", observation.toByteArray(),
                        observed.toByteArray()));
        verifyOriginalBTreeBinding(proposal, singleRequest, observation, observed);
    }

    private static void verifyOriginalBTreeBinding(LanceScalarIndexProposal proposal,
            LanceScalarIndexEvidence.Request singleRequest, LanceScalarIndexObserveRequest dualObservation,
            LanceScalarIndexObserveResult dualResult) {
        var rootManifest = receipt(proposal.reservation().manifestRelativePath(), 171, "single-manifest");
        var transaction = receipt(proposal.transactionRelativePath(), 119, "single-transaction");
        var index = receipt(proposal.indexDirectory() + "/pages.lance", 61, "single-pages");
        var manifestWire = NativeDatasetReadReceiptCodec.encodeObject(ROOT, rootManifest);
        var transactionWire = NativeDatasetReadReceiptCodec.encodeObject(ROOT, transaction);
        var indexWire = NativeDatasetReadReceiptCodec.encodeObject(ROOT, index);
        var request = dualObservation.toBuilder().setOriginal(singleRequest.wire()).setManifest(manifestWire)
                .setTransaction(transactionWire).clearIndexMembers().addIndexMembers(indexWire).build();
        var reply = dualResult.toBuilder().setProposalFingerprint(proposal.fingerprint())
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setObserveRequestSha256(dualResult.getObserveRequestSha256().toBuilder()
                        .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray()))))
                .setManifestSha256(manifestWire.getContentSha256())
                .setTransactionSha256(transactionWire.getContentSha256()).clearIndexMembers().addIndexMembers(indexWire).build();
        var parent = proposal.source().reference();
        var accepted = new AcceptedSourceSnapshot(parent.deployment(), parent.tenant(), parent.tableId(),
                parent.generation(), ROOT, parent.version() + 1, manifestWire.getRelativePath(),
                manifestWire.getContentSha256().getDigest().toByteArray(), parent.schemaSha256(),
                rootManifest.revision().sizeBytes(), "V2", proposal.fingerprint(), parent.acceptedOriginRevision(), SCOPE);
        var members = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        members.add(index);
        members.addAll(proposal.sourceData());
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var required = members.stream().map(r -> new CatalogObjectMembership.Required(r.uri(), r.revision().sizeBytes()));
        var digest = CatalogObjectMembership.verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(
                SourceRetentionIdentity.from(accepted), rootManifest, members.size(), digest);
        var catalog = singleRequest.wire().getCatalog();
        var run = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(
                java.util.UUID.randomUUID(), java.util.UUID.randomUUID(), "maintenance", 1,
                LanceCompactionAuthority.version(accepted.tableId(), accepted.version(), 6).token());
        var table = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE", accepted.tableId(),
                ROOT, HexFormat.of().formatHex(accepted.schemaSha256()));
        var budget = new org.pangrova.connector.api.compaction.CompactionPlan.Budget(1, 4096, 8, 4096, 4096, 8, 4096);
        var planning = new CompactionPlanningRequest(run, proposal.source().table().key(),
                table, budget, catalog, singleRequest.wire().getSecurity(), 1);
        var original = LanceCompactionAuthority.StageSource.complete(accepted, planning, closure, members);
        var verified = LanceScalarIndexEvidence.acceptedCompleteCoverage(accepted, 17, "id",
                request.toByteArray(), reply.toByteArray());
        var contributor = LanceScalarIndexEvidence.bindOriginalBTree(original, verified)
                .btreeContributor().orElseThrow();
        assertThat(contributor.segment()).isEqualTo(proposal.indexId());
        assertThat(contributor.fieldId()).isEqualTo(17);
        assertThat(contributor.membershipSha256()).isNotEqualTo(digest);
    }

    private static void verifySdkPreparedRoundTrip(LanceScalarIndexProposal base, CatalogExecutionBinding catalog,
            SecurityContext security, LanceScalarIndexEvidence.Lease lease, LanceScalarIndexEvidence.Worker worker) {
        var proposal = base.withSdkFragments(List.of(new LanceSdkScalarIndexRoster.Fragment(8, 12),
                new LanceSdkScalarIndexRoster.Fragment(2, 10), new LanceSdkScalarIndexRoster.Fragment(4, 10)));
        var request = LanceScalarIndexEvidence.request(proposal, catalog, security, lease, worker, 20);
        assertThat(proposal.fingerprint()).isNotEqualTo(base.fingerprint());
        assertThat(request.wire().getSdkFragmentsCount()).isEqualTo(3);
        assertThat(request.wire().getSecondSegmentUuid()).isEmpty();
        assertThat(LanceScalarIndexEvidence.reopenRequest(proposal, request.bytes()).bytes())
                .isEqualTo(request.bytes());
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.reopenRequest(base, request.bytes()));
        var manifest = ByteString.copyFromUtf8("fixture SDK manifest");
        var transaction = ByteString.copyFromUtf8("fixture SDK transaction");
        var result = LanceScalarIndexPrepareResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setPrepareRequestSha256(sum(ByteString.copyFrom(request.bytes())))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setIndexedRows(proposal.target().rows()).setSdkJoined(true)
                .setManifestBytes(manifest).setManifestSha256(sum(manifest))
                .setTransactionBytes(transaction).setTransactionSha256(sum(transaction));
        for (var fragment : proposal.sdkFragments()) {
            var id = new UUID(0, fragment.id());
            result.addSdkSegments(LanceScalarIndexSdkSegment.newBuilder().setFragmentId((int) fragment.id())
                    .setPhysicalIndexUuid(id.toString()));
            result.addIndexMembers(LanceScalarIndexMemberFact.newBuilder()
                    .setRelativePath("_indices/" + id + "/pages.lance").setSizeBytes(5).setContentSha256(sum(manifest)));
        }
        var prepared = LanceScalarIndexEvidence.prepared(request, result.build());
        var reopened = LanceScalarIndexEvidence.reopenPrepared(request, prepared.bytes());
        assertThat(reopened.candidate().sdkRoster().orElseThrow().segments()).hasSize(3);
        assertThat(reopened.bytes()).isEqualTo(prepared.bytes());
        assertThat(reopened.candidate().outputs()).hasSize(5);
        verifyThreeSegmentBinding(proposal, reopened, lease);
        assertThatIllegalArgumentException().isThrownBy(() ->
                LanceScalarIndexEvidence.prepared(request, result.clearSdkSegments().build()));
    }

    private static void verifyThreeSegmentBinding(LanceScalarIndexProposal proposal,
            LanceScalarIndexEvidence.Prepared prepared, LanceScalarIndexEvidence.Lease lease) {
        var outputs = prepared.candidate().outputs().stream()
                .map(o -> o.verified(ROOT, o.target().acknowledged("original-version"), o.sha256())).toList();
        var verified = LanceScalarIndexEvidence.requireVerified(prepared, outputs);
        var observer = new LanceScalarIndexEvidence.Worker("observer",
                "00000000-0000-0000-0000-000000000010", "00000000-0000-0000-0000-000000000011");
        var observation = LanceScalarIndexEvidence.observe(prepared, verified, lease, observer, 1024);
        var wire = observation.wire();
        var roster = prepared.candidate().sdkRoster().orElseThrow();
        var members = new java.util.ArrayList<>(verified.indexMembers());
        members.addAll(proposal.sourceData());
        var digest = digest(members);
        var reply = LanceScalarIndexObserveResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setObserveRequestSha256(sum(ByteString.copyFrom(observation.bytes())))
                .setPrepareResponseSha256(wire.getPrepareResponseSha256())
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setFieldName(proposal.fieldName())
                .setIndexName(proposal.indexName())
                .setKind(LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE).setIndexedRows(proposal.indexedRows())
                .setCompleteCoverage(true).setSdkJoined(true).setManifestSha256(wire.getManifest().getContentSha256())
                .setTransactionSha256(wire.getTransaction().getContentSha256())
                .setCompleteMembershipSha256(wire.getPrepareResponseSha256().toBuilder()
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))))
                .setSdkRosterSha256(wire.getPrepareResponseSha256().toBuilder()
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(roster.sha256()))))
                .addAllOriginalDataMembers(wire.getOriginal().getExactReceipts().getObjectsList())
                .addAllIndexMembers(wire.getIndexMembersList()).build();
        var result = LanceScalarIndexEvidence.observed(observation, reply);
        var parent = proposal.source().reference();
        var accepted = new AcceptedSourceSnapshot(parent.deployment(), parent.tenant(), parent.tableId(),
                parent.generation(), ROOT, parent.version() + 1, wire.getManifest().getRelativePath(),
                wire.getManifest().getContentSha256().getDigest().toByteArray(), parent.schemaSha256(),
                verified.manifest().revision().sizeBytes(), "V2", proposal.fingerprint(),
                parent.acceptedOriginRevision(), SCOPE);
        var coverage = LanceScalarIndexEvidence.acceptedCompleteCoverage(accepted, 17, "id",
                observation.bytes(), result.bytes());
        var run = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(
                UUID.randomUUID(), UUID.randomUUID(), "maintenance", 1,
                LanceCompactionAuthority.version(accepted.tableId(), accepted.version(), 6).token());
        var table = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE", accepted.tableId(),
                ROOT, HexFormat.of().formatHex(accepted.schemaSha256()));
        var budget = new org.pangrova.connector.api.compaction.CompactionPlan.Budget(1, 4096, 8, 4096, 4096, 8, 4096);
        var planning = new CompactionPlanningRequest(run, proposal.source().table().key(), table, budget,
                wire.getOriginal().getCatalog(), wire.getOriginal().getSecurity(), 1);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(accepted), verified.manifest(),
                members.size(), digest);
        var source = LanceCompactionAuthority.StageSource.complete(accepted, planning, closure, members);
        var anchor = LanceScalarIndexEvidence.bindOriginalBTree(source, coverage).btreeContributor().orElseThrow();
        assertThat(anchor.segment()).isEqualTo(new UUID(0, 2));
        assertThat(anchor.membershipSha256()).isEqualTo(digest(verified.indexMembers()));

        var member = members.get(2);
        var target = prepared.candidate().outputs().get(2).target();
        members.set(2, new CatalogObjectMembership.ExactReceipt(
                member.uri(), target.acknowledged("different-version"), member.sha256()));
        var changed = new AcceptedSourceClosure(SourceRetentionIdentity.from(accepted), verified.manifest(),
                members.size(), digest(members));
        var replaced = LanceCompactionAuthority.StageSource.complete(accepted, planning, changed, members);
        org.assertj.core.api.Assertions.assertThatIllegalStateException()
                .isThrownBy(() -> LanceScalarIndexEvidence.bindOriginalBTree(replaced, coverage))
                .withMessageContaining("original observed versions");
    }

    private static String digest(List<CatalogObjectMembership.ExactReceipt> members) {
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var required = members.stream()
                .map(r -> new CatalogObjectMembership.Required(r.uri(), r.revision().sizeBytes()));
        return CatalogObjectMembership.verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
    }

    private static Checksum sum(ByteString payload) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(payload.toByteArray()))).build();
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String path, long size, String version) {
        return receipt(ROOT, StorageType.S3, path, size, version);
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String root, StorageType provider, String path,
            long size, String version) {
        return new CatalogObjectMembership.ExactReceipt(root + "/" + path,
                new ExactObjectRevision(provider, SCOPE, "warehouse/table.lance/" + path, version, size),
                Sha256Digests.sha256Hex(path.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
}
