package org.pangrova.protocol.catalog;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.BaseObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.CandidateObservation;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.Closure;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deterministic protocol examples; no example object revision is a provider or Native qualification. */
class LanceSchemaEvolutionCandidateProofTest {
    private static final String ROOT = "s3://bucket/db/table.lance";
    private static final String ROUTE = Sha256Digests.sha256Hex("route");
    private static final String BASE = Sha256Digests.sha256Hex("base");
    private static final String TARGET = Sha256Digests.sha256Hex("target");
    private static final String OLD_SCHEMA = Sha256Digests.sha256Hex("old schema");
    private static final String NEW_SCHEMA = Sha256Digests.sha256Hex("new schema");
    private static final String FIELD_CODEC = Sha256Digests.sha256Hex("example field codec");
    private static final String FIELD = Sha256Digests.sha256Hex("example field semantics");
    private static final CatalogObjectMembership.Scope SCOPE = new CatalogObjectMembership.Scope(ROUTE, ROOT);
    private static final SourceSchemaEvolutionIntent.RenameColumn RENAME =
            new SourceSchemaEvolutionIntent.RenameColumn(1, "label", "title");
    private static final List<FieldEvidence> OLD_FIELDS = List.of(new FieldEvidence(0, -1, "key", FIELD),
            new FieldEvidence(1, -1, "label", FIELD), new FieldEvidence(2, 1, "child", FIELD));
    private static final List<FieldEvidence> NEW_FIELDS = List.of(new FieldEvidence(0, -1, "key", FIELD),
            new FieldEvidence(1, -1, "title", FIELD), new FieldEvidence(2, 1, "child", FIELD));

    @Test
    void onlyExactOriginalReceiptClosureAndSingleRenameQualifyStructurally() {
        var fixture = fixture();
        var verified = LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                fixture.base(), fixture.candidate());
        assertThat(verified.candidateFingerprint()).isEqualTo(TARGET);
        assertThat(verified.targetManifest()).isEqualTo(fixture.target());
        assertThat(verified.targetTransaction()).isEqualTo(fixture.transaction());
        assertThat(verified.dataObjects()).isEqualTo(2);
        assertThat(verified.dataMembershipSha256()).isEqualTo(fixture.admitted().dataMembershipSha256());
        assertThat(verified.acceptedBase()).isEqualTo(fixture.admitted());
    }

    @Test
    void originalDurableReceiptCannotBeReplacedByAnotherObservationOfSameBytes() {
        var fixture = fixture();
        var currentBase = replaceVersion(fixture.baseManifest(), "current-v2");
        var observed = new ManifestEvidence(1, 3, OLD_SCHEMA, currentBase, FIELD_CODEC, OLD_FIELDS);
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                new BaseObservation(observed, fixture.admitted(), closure(fixture.data())),
                fixture.candidate())).hasMessageContaining("original durable accepted receipts");

        var differentData = List.of(replaceVersion(fixture.data().get(0), "current-v2"), fixture.data().get(1));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                new BaseObservation(fixture.base().manifest(), fixture.admitted(), closure(differentData)),
                fixture.candidate())).hasMessageContaining("original durable accepted receipts");
    }

    @Test
    void metadataOnlyRenameCannotChangeDataMembershipOrTransactionOrOtherFields() {
        var fixture = fixture();
        var changedData = List.of(fixture.data().get(0), replaceVersion(fixture.data().get(1), "new-v2"));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                fixture.base(), new CandidateObservation(fixture.candidate().manifest(), fixture.transaction(),
                        RENAME, closure(changedData)))).hasMessageContaining("data dependency closure");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                fixture.base(), new CandidateObservation(fixture.candidate().manifest(), fixture.transaction(),
                        RENAME, closure(List.of(fixture.data().get(1))))))
                .hasMessageContaining("data dependency closure");
        var wrongChange = new SourceSchemaEvolutionIntent.RenameColumn(1, "label", "other");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                fixture.base(), new CandidateObservation(fixture.candidate().manifest(), fixture.transaction(),
                        wrongChange, closure(fixture.data())))).hasMessageContaining("transaction");
        var wrongField = new ManifestEvidence(2, 3, NEW_SCHEMA, fixture.target(), FIELD_CODEC,
                List.of(NEW_FIELDS.get(0), NEW_FIELDS.get(1),
                        new FieldEvidence(2, 1, "child", Sha256Digests.sha256Hex("other type"))));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(fixture.intent(), fixture.reservation(),
                fixture.base(), new CandidateObservation(wrongField, fixture.transaction(), RENAME,
                        closure(fixture.data())))).hasMessageContaining("another retained field");
    }

    @Test
    void scopeAndLineageCannotBeInferredFromUnscopedHistoryOrAmbiguousFieldNames() {
        var fixture = fixture();
        var base = fixture.intent().base();
        var original = base.reference();
        var unscoped = new AcceptedSourceSnapshot(original.deployment(), original.tenant(), original.tableId(),
                original.generation(), original.datasetUri(), original.version(), original.manifestRelativePath(),
                original.manifestSha256(), original.schemaSha256(), original.manifestSize(), original.namingScheme(),
                original.membershipId(), original.acceptedOriginRevision());
        var legacy = new SourceSchemaEvolutionIntent("rename", new SourceSnapshot(base.table(), unscoped),
                fixture.intent().target(), RENAME);
        var reservation = new SourcePublicationReservation(base.table(), "rename", TARGET, candidatePath(),
                Optional.of(unscoped));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireExactScope(legacy, reservation))
                .hasMessageContaining("original exact storage scope");
        var ambiguous = List.of(NEW_FIELDS.get(0), NEW_FIELDS.get(1), new FieldEvidence(2, 1, "child", FIELD),
                new FieldEvidence(3, 1, "child", FIELD));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireRenameLineage(RENAME, OLD_FIELDS, ambiguous))
                .hasMessageContaining("ambiguous");
    }

    @Test
    void metadataOnlyDropRetainsEveryOriginalPhysicalDependency() {
        var fixture = fixture();
        var drop = new SourceSchemaEvolutionIntent.DropColumn(1, "label");
        var intent = new SourceSchemaEvolutionIntent(fixture.intent().executionId(), fixture.intent().base(),
                fixture.intent().target(), drop);
        var manifest = new ManifestEvidence(2, 3, NEW_SCHEMA, fixture.target(), FIELD_CODEC,
                List.of(OLD_FIELDS.get(0)));
        var proof = LanceSchemaEvolutionCandidateProof.verify(intent, fixture.reservation(), fixture.base(),
                new CandidateObservation(manifest, fixture.transaction(), drop, closure(fixture.data())));
        assertThat(proof.dataMembershipSha256()).isEqualTo(fixture.admitted().dataMembershipSha256());
        assertThat(proof.dataObjects()).isEqualTo(2);
        // Logical removal never grants removal of a separately materialized or Blob carrier.
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(intent, fixture.reservation(),
                fixture.base(), new CandidateObservation(manifest, fixture.transaction(), drop,
                        closure(List.of(fixture.data().get(1)))))).hasMessageContaining("data dependency closure");
    }

    @Test
    void metadataOnlyDropRequiresExactRootSubtreeAndEveryOtherFieldUnchanged() {
        var drop = new SourceSchemaEvolutionIntent.DropColumn(1, "label");
        var key = OLD_FIELDS.get(0);
        var retained = List.of(key);
        LanceSchemaEvolutionCandidateProof.requireDropLineage(drop, OLD_FIELDS, retained);
        var child = new SourceSchemaEvolutionIntent.DropColumn(2, "child");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireDropLineage(child, OLD_FIELDS,
                List.of(key, OLD_FIELDS.get(1)))).hasMessageContaining("requested user root");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireDropLineage(drop, OLD_FIELDS,
                List.of(new FieldEvidence(0, -1, "key", Sha256Digests.sha256Hex("different type")))))
                .hasMessageContaining("retained field identities");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireDropLineage(drop, OLD_FIELDS,
                List.of(key, new FieldEvidence(2, -1, "unrelated", FIELD))))
                .hasMessageContaining("retained field identities");
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireDropLineage(drop, OLD_FIELDS,
                List.of(key, OLD_FIELDS.get(1)))).hasMessageContaining("retained field identities");
        var internal = new FieldEvidence(3, -1, "_pangrova_logical_row_id", FIELD);
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireDropLineage(drop,
                List.of(OLD_FIELDS.get(1), internal), List.of(internal))).hasMessageContaining("non-final user field");
        assertThatThrownBy(() -> new SourceSchemaEvolutionIntent.DropColumn(3, "_pangrova_logical_row_id"))
                .hasMessageContaining("removable user field");
    }

    @Test
    void nullableAdditionPreservesOriginalDataAndAppendsOnlyTheAllocatedUserRoot() {
        var fixture = fixture();
        var declaration = new Schema(List.of(Field.nullable("quality", new ArrowType.Int(64, true))));
        var change = new SourceSchemaEvolutionIntent.AddNullableColumn(7, "quality", declaration.serializeAsMessage());
        var intent = new SourceSchemaEvolutionIntent(fixture.intent().executionId(), fixture.intent().base(),
                fixture.intent().target(), change);
        var root = new FieldEvidence(7, -1, "quality", FIELD);
        var fields = new java.util.ArrayList<>(OLD_FIELDS);
        fields.add(root);
        var manifest = new ManifestEvidence(2, 3, NEW_SCHEMA, fixture.target(), FIELD_CODEC, fields);
        var proof = LanceSchemaEvolutionCandidateProof.verify(intent, fixture.reservation(), fixture.base(),
                new CandidateObservation(manifest, fixture.transaction(), change, closure(fixture.data())));
        assertThat(proof.dataMembershipSha256()).isEqualTo(fixture.admitted().dataMembershipSha256());
        fields.set(OLD_FIELDS.size(), new FieldEvidence(6, -1, "quality", FIELD));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireNullableAdditionLineage(
                change, OLD_FIELDS, fields)).hasMessageContaining("allocated root");
        fields.set(OLD_FIELDS.size(), root);
        fields.set(0, new FieldEvidence(0, -1, "changed", FIELD));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireNullableAdditionLineage(
                change, OLD_FIELDS, fields)).hasMessageContaining("retained field tree");
    }

    @Test
    void wideningReplacesExactlyOneOriginalObjectAndKeepsUnrelatedFieldIdentity() {
        var fixture = fixture();
        var source = fixture.intent().base();
        var schema = new Schema(List.of(Field.nullable("key", new ArrowType.Int(64, true))));
        var change = new SourceSchemaEvolutionIntent.ChangeColumnType(0, "key", schema.serializeAsMessage(), 7);
        var intent = new SourceSchemaEvolutionIntent("rename", source, fixture.intent().target(), change);
        var data = List.of(fixture.data().get(1));
        var inputs = closure(data);
        var seal = CatalogObjectMembership.verifyExact(SCOPE, inputs.selected(), inputs.receipts());
        var accepted = new AcceptedSourceClosure(SourceRetentionIdentity.from(source.reference()),
                fixture.baseManifest(), seal.objectCount(SCOPE), seal.digest(SCOPE));
        var original = new ManifestEvidence(1, 3, OLD_SCHEMA, fixture.baseManifest(), FIELD_CODEC,
                OLD_FIELDS.subList(0, 2));
        var replacement = new FieldEvidence(7, -1, "key", Sha256Digests.sha256Hex("new semantics"));
        var updated = new ManifestEvidence(2, 3, NEW_SCHEMA, fixture.target(), FIELD_CODEC,
                List.of(replacement, OLD_FIELDS.get(1)));
        var output = receipt("data/target.lance", "issued", 512, Sha256Digests.sha256Hex("new data"));
        var proof = LanceSchemaEvolutionCandidateProof.verify(intent, fixture.reservation(),
                new BaseObservation(original, accepted, closure(data)),
                new CandidateObservation(updated, fixture.transaction(), change, closure(List.of(output))));
        assertThat(proof.rewrittenData()).contains(output);
        assertThat(proof.dataMembershipSha256()).isNotEqualTo(accepted.dataMembershipSha256());
        for (var invalid : List.of(data, List.of(data.get(0), output), List.<ExactReceipt>of())) {
            assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.verify(intent, fixture.reservation(),
                    new BaseObservation(original, accepted, closure(data)),
                    new CandidateObservation(updated, fixture.transaction(), change, closure(invalid))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireRewriteLineage(change,
                original.fields(), List.of(replacement, NEW_FIELDS.get(1)))).isInstanceOf(IllegalArgumentException.class);
    }

    private static Fixture fixture() {
        var deployment = new SourceCatalogDeployment("catalog", "incarnation", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "table"));
        var base = new SourceTableState(key, "table-id", ROOT, 1, 2, 1, 3, bytes(OLD_SCHEMA), new byte[]{1});
        var target = new SourceTableState(key, "table-id", ROOT, 1, 3, 2, 3, bytes(NEW_SCHEMA), new byte[]{2});
        var baseManifest = receipt("_pangrova/prepared/" + BASE + ".manifest", "original",
                48, Sha256Digests.sha256Hex("base manifest"));
        var reference = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, ROOT, 1,
                "_pangrova/prepared/" + BASE + ".manifest", bytes(baseManifest.sha256()), bytes(OLD_SCHEMA),
                baseManifest.revision().sizeBytes(), "V2", BASE, 1, ROUTE);
        var intent = new SourceSchemaEvolutionIntent("rename", new SourceSnapshot(base, reference), target, RENAME);
        var reservation = new SourcePublicationReservation(base, "rename", TARGET, candidatePath(),
                Optional.of(reference), ROUTE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var candidate = receipt(candidatePath(), "candidate", 50, Sha256Digests.sha256Hex("target manifest"));
        var transaction = receipt("_transactions/rename.txn", "transaction", 10, Sha256Digests.sha256Hex("transaction"));
        var data = List.of(receipt("_blobs/object.blob", "original", 32, Sha256Digests.sha256Hex("blob")),
                receipt("data/carrier.lance", "original", 128, Sha256Digests.sha256Hex("data")));
        var closure = closure(data);
        var seal = CatalogObjectMembership.verifyExact(SCOPE, closure.selected(), closure.receipts());
        var accepted = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), baseManifest,
                seal.objectCount(SCOPE), seal.digest(SCOPE));
        return new Fixture(intent, reservation, accepted, baseManifest, candidate, transaction, data);
    }

    private static Closure closure(List<ExactReceipt> receipts) {
        var required = receipts.stream().map(item -> new Required(item.uri(), item.revision().sizeBytes())).toList();
        return new Closure(required.iterator(), receipts.iterator());
    }

    private static ExactReceipt replaceVersion(ExactReceipt receipt, String version) {
        var revision = receipt.revision();
        return new ExactReceipt(receipt.uri(), new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), version, revision.sizeBytes()), receipt.sha256());
    }

    private static ExactReceipt receipt(String path, String version, long size, String content) {
        return new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, ROUTE, "db/table.lance/" + path, version, size), content);
    }

    private static String candidatePath() { return "_pangrova/prepared/" + TARGET + ".manifest"; }
    private static byte[] bytes(String hex) { return HexFormat.of().parseHex(hex); }

    private record Fixture(SourceSchemaEvolutionIntent intent, SourcePublicationReservation reservation,
            AcceptedSourceClosure admitted, ExactReceipt baseManifest, ExactReceipt target, ExactReceipt transaction,
            List<ExactReceipt> data) {
        BaseObservation base() {
            return new BaseObservation(new ManifestEvidence(1, 3, OLD_SCHEMA, baseManifest, FIELD_CODEC, OLD_FIELDS),
                    admitted, closure(data));
        }
        CandidateObservation candidate() {
            return new CandidateObservation(new ManifestEvidence(2, 3, NEW_SCHEMA, target, FIELD_CODEC, NEW_FIELDS),
                    transaction, RENAME, closure(data));
        }
    }
}
