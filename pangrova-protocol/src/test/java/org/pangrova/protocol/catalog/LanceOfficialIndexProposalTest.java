package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberFact;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveResult;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareResult;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireResult;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;
import org.pangrova.protocol.v2.SecurityContext;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOfficialIndexProposalTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);

    @Test
    void stableVectorWidthAndPinnedTextProfileHaveDistinctCanonicalOriginalIdentities() {
        var fixture = source();
        var vector = proposal(fixture, vector(4), fixture.data());
        var same = proposal(fixture, vector(4), List.of(fixture.data().get(1), fixture.data().get(0)));
        var wider = proposal(fixture, vector(8), fixture.data());
        var text = proposal(fixture, text(), fixture.data());

        assertThat(same.fingerprint()).isEqualTo(vector.fingerprint());
        assertThat(same.indexId()).isEqualTo(vector.indexId());
        assertThat(same.transactionId()).isEqualTo(vector.transactionId()).isNotEqualTo(vector.indexId());
        assertThat(wider.fingerprint()).isNotEqualTo(vector.fingerprint());
        assertThat(text.fingerprint()).isNotEqualTo(vector.fingerprint());
        assertThat(text.indexId()).isNotEqualTo(vector.indexId());
        assertThat(vector.kindTag()).isEqualTo(1);
        assertThat(vector.parameter()).isEqualTo(4);
        assertThat(text.kindTag()).isEqualTo(2);
        assertThat(text.parameter()).isEqualTo(1);
        assertThat(vector.reservation().baseSnapshot()).contains(fixture.source().reference());
        assertThat(vector.reservation().fingerprint()).isEqualTo(vector.fingerprint());
        var scalar = new LanceScalarIndexProposal("query", "alice", fixture.source(), fixture.target(),
                fixture.closure(), fixture.data(), 17, "field", "field_idx", SourceScalarIndexKind.BTREE,
                new LanceScalarIndexProposal.Budget(256, 512, 4, 4096));
        assertThat(vector.fingerprint()).isNotEqualTo(scalar.fingerprint());
        assertThat(text.fingerprint()).isNotEqualTo(scalar.fingerprint());
    }

    @Test
    void exactVectorAndTextMetadataFactsRemainTypedThroughOriginalIndependentObservation() {
        verifyExactTypedMetadataFacts(1);
    }

    @Test
    void zeroBasedOfficialTextPartitionRetainsExactOriginalIndependentObservation() {
        verifyExactTypedMetadataFacts(0);
    }

    private static void verifyExactTypedMetadataFacts(int textPartition) {
        var fixture = source();
        for (var spec : List.of(vector(4), text())) {
            var proposal = proposal(fixture, spec, fixture.data());
            var request = request(proposal);
            assertThat(LanceOfficialIndexEvidence.reopenRequest(proposal, request.bytes()).wire())
                    .isEqualTo(request.wire());
            var manifest = ByteString.copyFromUtf8("fixture manifest");
            var transaction = ByteString.copyFromUtf8("fixture transaction");
            // Pure protocol fixture only: the independently joined real SDK produces these facts in its own worker.
            var details = LanceOfficialIndexEvidence.detailsSha256("fixture/official-kind-" + proposal.kindTag(),
                    ByteString.copyFromUtf8("typed index details"));
            var prepared = prepare(request, manifest, transaction, details, textPartition);
            assertThat(LanceOfficialIndexEvidence.reopenPrepared(request, prepared.bytes()).wire())
                    .isEqualTo(prepared.wire());
            var outputs = prepared.candidate().outputs();
            int indexMembers = proposal.kindTag() == 1 ? 2 : 4;
            assertThat(outputs).hasSize(indexMembers + 2);
            assertThat(outputs.subList(0, indexMembers)).extracting(LanceOfficialIndexCandidate.Output::role)
                    .containsOnly(LanceIndexObjectRole.INDEX);
            assertThat(outputs.get(indexMembers).role()).isEqualTo(LanceIndexObjectRole.TRANSACTION);
            assertThat(outputs.get(indexMembers + 1).role()).isEqualTo(LanceIndexObjectRole.MANIFEST);
            assertThat(prepared.candidate().metadataBytes(outputs.get(0))).isEmpty();
            assertThat(prepared.candidate().metadataBytes(outputs.get(indexMembers))).contains(transaction);
            assertThat(prepared.candidate().metadataBytes(outputs.get(indexMembers + 1))).contains(manifest);
            var exact = outputs.stream().map(value -> value.verified(ROOT,
                    value.target().acknowledged("receipt-" + value.role() + "-" + value.relativePath()),
                    value.sha256())).toList();
            var verified = LanceOfficialIndexEvidence.requireVerified(prepared, exact);
            var observe = LanceOfficialIndexEvidence.observe(prepared, verified, lease(), worker(), 4096);
            assertThat(LanceOfficialIndexEvidence.reopenObserve(prepared, verified, observe.bytes()).wire())
                    .isEqualTo(observe.wire());
            var observed = observation(proposal, prepared, observe, verified, details);
            assertThat(LanceOfficialIndexEvidence.reopenObserved(observe, observed.bytes()).wire())
                    .isEqualTo(observed.wire());
            var retirement = LanceOfficialIndexEvidence.retire(observed, lease());
            assertThat(retirement.getObserved().getSpec()).isEqualTo(spec);
            assertThat(retirement.getObserved().getIndexDetailsSha256()).isEqualTo(checksum(details));
            LanceOfficialIndexEvidence.requireRetired(observed, LanceOfficialIndexRetireResult.newBuilder()
                    .setProposalFingerprint(proposal.fingerprint())
                    .setPrepareResponseSha256(checksum(prepared.digest()))
                    .setObservationResponseSha256(checksum(observed.digest())).setSdkRetired(true).build());
            assertThat(observed.members()).hasSize(2 + indexMembers);
            requireDirectAcceptedObservation(proposal, observe, observed);
            var retained = verified.indexMembers();
            assertThat(LanceOfficialIndexEvidence.requireOriginalVersionedMembers(observed,
                    retained.stream().sorted(Comparator.comparing(ExactReceipt::uri).reversed()).toList()))
                    .containsExactlyElementsOf(retained.stream().sorted(Comparator.comparing(ExactReceipt::uri))
                            .toList());
            var first = retained.get(0);
            var replacement = new ArrayList<>(retained);
            replacement.set(0, new ExactReceipt(first.uri(),
                    new ExactObjectRevision(first.revision().provider(), first.revision().scopeSha256(),
                            first.revision().objectKey(), "replacement-version", first.revision().sizeBytes()),
                    first.sha256()));
            assertThatThrownBy(() -> LanceOfficialIndexEvidence.requireOriginalVersionedMembers(observed, replacement))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> LanceOfficialIndexEvidence.requireOriginalVersionedMembers(
                    observed, retained.subList(1, retained.size()))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void requireDirectAcceptedObservation(LanceOfficialIndexProposal proposal,
            LanceOfficialIndexEvidence.Observe observe, LanceOfficialIndexEvidence.Observed observed) {
        var original = proposal.source().reference();
        var target = proposal.target();
        var manifest = observe.verified().manifest();
        byte[] manifestSha256 = HexFormat.of().parseHex(manifest.sha256());
        var fingerprint = proposal.reservation().fingerprint();
        var accepted = adoptedIndex(proposal, fingerprint, manifestSha256, manifest.revision().sizeBytes());
        assertThat(LanceOfficialIndexEvidence.acceptedOriginalMembers(accepted, proposal.fieldId(),
                proposal.fieldName(), observe.bytes(), observed.bytes()))
                .containsExactlyElementsOf(observe.verified().indexMembers().stream()
                        .sorted(Comparator.comparing(ExactReceipt::uri)).toList());
        assertThat(accepted.version()).isEqualTo(original.version() + 1).isEqualTo(target.version());

        var wrongManifest = manifestSha256.clone();
        wrongManifest[0] ^= 1;
        var otherManifest = adoptedIndex(proposal, fingerprint, wrongManifest, manifest.revision().sizeBytes());
        var otherPublication = adoptedIndex(proposal, "0".repeat(64), manifestSha256, manifest.revision().sizeBytes());
        for (var different : List.of(otherManifest, otherPublication)) {
            assertThatThrownBy(() -> LanceOfficialIndexEvidence.acceptedOriginalMembers(different,
                    proposal.fieldId(), proposal.fieldName(), observe.bytes(), observed.bytes()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> LanceOfficialIndexEvidence.acceptedOriginalMembers(accepted, proposal.fieldId() + 1,
                proposal.fieldName(), observe.bytes(), observed.bytes())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceOfficialIndexEvidence.acceptedOriginalMembers(accepted, proposal.fieldId(),
                "other_field", observe.bytes(), observed.bytes())).isInstanceOf(IllegalArgumentException.class);
        var resultWithoutJoinedWorker = observed.wire().toBuilder().setSdkJoined(false).build().toByteArray();
        assertThatThrownBy(() -> LanceOfficialIndexEvidence.acceptedOriginalMembers(accepted, proposal.fieldId(),
                proposal.fieldName(), observe.bytes(), resultWithoutJoinedWorker))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static AcceptedSourceSnapshot adoptedIndex(LanceOfficialIndexProposal proposal, String fingerprint,
            byte[] manifestSha256, long manifestSize) {
        var original = proposal.source().reference();
        var target = proposal.target();
        return new AcceptedSourceSnapshot(original.deployment(), target.key().tenant(), target.tableId(),
                target.generation(), target.datasetUri(), target.version(),
                "_pangrova/prepared/" + fingerprint + ".manifest", manifestSha256, target.schemaSha256(), manifestSize,
                original.namingScheme(), fingerprint, original.acceptedOriginRevision(),
                proposal.reservation().exactRevisionScopeSha256());
    }

    @Test
    void actualDetailsDigestUsesIndependentFramedTypeAndPayloadBytes() {
        var payload = ByteString.copyFrom(new byte[] {0, 1, 2, 3, 4});
        assertThat(LanceOfficialIndexEvidence.detailsSha256("type.googleapis.com/example.IndexDetails", payload))
                .isEqualTo("c06b3c5361bb3d2714f6ccae3fc80aadf6dba3d48cdb2f6a9359c2ebdfee8b0e");
    }

    private static LanceOfficialIndexEvidence.Request request(LanceOfficialIndexProposal proposal) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("deployment")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.copyFromUtf8("catalog"))).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice").build();
        return LanceOfficialIndexEvidence.request(proposal, catalog, security, lease(), worker(), 1_000_000);
    }

    private static LanceOfficialIndexEvidence.Lease lease() {
        return new LanceOfficialIndexEvidence.Lease("owner", "incarnation", 1, 1, 2_000_000);
    }

    private static LanceOfficialIndexEvidence.Worker worker() {
        return new LanceOfficialIndexEvidence.Worker("worker", "123e4567-e89b-12d3-a456-426614174000",
                "123e4567-e89b-12d3-a456-426614174001");
    }

    private static LanceOfficialIndexEvidence.Prepared prepare(LanceOfficialIndexEvidence.Request request,
            ByteString manifest, ByteString transaction, String details, int textPartition) {
        var proposal = request.proposal();
        var result = LanceOfficialIndexPrepareResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setPrepareRequestSha256(checksum(request.digest())).setIndexUuid(proposal.indexId().toString())
                .setTransactionUuid(proposal.transactionId().toString()).setStableFieldId(proposal.fieldId())
                .setIndexedRows(proposal.target().rows()).setManifestBytes(manifest)
                .setManifestSha256(ProtocolChecksums.sha256(manifest)).setTransactionBytes(transaction)
                .setTransactionSha256(ProtocolChecksums.sha256(transaction)).setSpec(proposal.spec())
                .setIndexDetailsSha256(checksum(details)).setSdkJoined(true);
        String part = "part_" + textPartition;
        var names = proposal.kindTag() == 1 ? List.of("auxiliary.idx", "index.idx")
                : List.of("metadata.lance", part + "_docs.lance", part + "_invert.lance", part + "_tokens.lance");
        for (String name : names) {
            result.addIndexMembers(member(proposal.indexDirectory() + "/" + name, 29));
        }
        return LanceOfficialIndexEvidence.prepared(request, result.build());
    }

    private static LanceOfficialIndexEvidence.Observed observation(LanceOfficialIndexProposal proposal,
            LanceOfficialIndexEvidence.Prepared prepared, LanceOfficialIndexEvidence.Observe observe,
            LanceOfficialIndexEvidence.Verified verified, String details) {
        var members = new ArrayList<ExactReceipt>(proposal.sourceData());
        members.addAll(verified.indexMembers());
        members.sort(Comparator.comparing(ExactReceipt::uri));
        var membership = membership(members);
        var result = LanceOfficialIndexObserveResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setObserveRequestSha256(checksum(observe.digest())).setPrepareResponseSha256(checksum(prepared.digest()))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setFieldName(proposal.fieldName()).setIndexName(proposal.indexName())
                .setSpec(proposal.spec()).setIndexedRows(proposal.target().rows()).setCompleteCoverage(true)
                .setManifestSha256(checksum(verified.manifest().sha256()))
                .setTransactionSha256(checksum(verified.transaction().sha256()))
                .setCompleteMembershipSha256(checksum(membership)).setIndexDetailsSha256(checksum(details))
                .setSdkJoined(true);
        proposal.sourceData().forEach(receipt ->
                result.addOriginalDataMembers(NativeDatasetReadReceiptCodec.encodeObject(ROOT, receipt)));
        verified.indexMembers().forEach(receipt ->
                result.addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(ROOT, receipt)));
        return LanceOfficialIndexEvidence.observed(observe, result.build());
    }

    private static LanceOfficialIndexMemberFact member(String path, long size) {
        return LanceOfficialIndexMemberFact.newBuilder().setRelativePath(path).setSizeBytes(size)
                .setContentSha256(checksum(Sha256Digests.sha256Hex(path))).build();
    }

    private static Checksum checksum(String value) { return checksum(HexFormat.of().parseHex(value)); }

    private static Checksum checksum(byte[] value) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(value)).build();
    }

    private static LanceOfficialIndexProposal proposal(Fixture fixture, LanceOfficialIndexSpec spec,
            List<ExactReceipt> data) {
        return new LanceOfficialIndexProposal("query", "alice", fixture.source(), fixture.target(), fixture.closure(),
                data, 17, "field", "field_idx", spec, new LanceOfficialIndexProposal.Budget(256, 512, 4, 4096));
    }

    private static LanceOfficialIndexSpec vector(int dimensions) {
        return LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
                .setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(dimensions)).build();
    }

    private static LanceOfficialIndexSpec text() {
        return LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
                .setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                        LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15)).build();
    }

    private record Fixture(SourceSnapshot source, SourceTableState target, AcceptedSourceClosure closure,
            List<ExactReceipt> data) {}

    private static Fixture source() {
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        byte[] schema = Sha256Digests.sha256().digest(new byte[] {17});
        var base = new SourceTableState(key, "table-id", ROOT, 1, 5, 4, 32, schema, new byte[] {4, 5, 32});
        var target = new SourceTableState(key, "table-id", ROOT, 1, 6, 5, 32, schema, new byte[] {5, 6, 32});
        var memberId = "b".repeat(64);
        var manifest = receipt("_pangrova/prepared/" + memberId + ".manifest", 17, "version-manifest");
        var reference = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "deployment", 1),
                "tenant", base.tableId(), base.generation(), ROOT, base.version(),
                "_pangrova/prepared/" + memberId + ".manifest", HexFormat.of().parseHex(manifest.sha256()),
                schema, manifest.revision().sizeBytes(), "V2", memberId, 1, SCOPE);
        var source = new SourceSnapshot(base, reference);
        var data = List.of(receipt("data/first.lance", 71, "version-first"),
                receipt("data/second.lance", 89, "version-second"));
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), manifest, 2, membership(data));
        return new Fixture(source, target, closure, data);
    }

    private static String membership(List<ExactReceipt> data) {
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var required = data.stream().map(value ->
                new CatalogObjectMembership.Required(value.uri(), value.revision().sizeBytes())).iterator();
        return CatalogObjectMembership.verifyExact(scope, required, data.iterator()).digest(scope);
    }

    private static ExactReceipt receipt(String path, long size, String version) {
        return new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table.lance/" + path, version, size),
                Sha256Digests.sha256Hex(path.getBytes(StandardCharsets.UTF_8)));
    }
}
