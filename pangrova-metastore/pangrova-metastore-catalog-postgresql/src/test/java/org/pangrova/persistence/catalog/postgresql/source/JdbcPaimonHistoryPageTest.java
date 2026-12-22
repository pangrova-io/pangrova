package org.pangrova.persistence.catalog.postgresql.source;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcPaimonHistoryPageTest {
    private static final String HASH = "a".repeat(64);
    private final PaimonRetainedPublication.Root root = new PaimonRetainedPublication.Root(
            new SourceCatalogDeployment("lake", "installed", 1), "tenant", UUID.randomUUID(),
            "main", "db", "orders", new CatalogObjectMembership.Scope(HASH, "s3://bucket/lake/orders"), 0, HASH);

    @Test
    void pointLookupRejectsTheTableRootBeforeOpeningJdbc() {
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.memberByUri(null, publication(root, 1),
                root.scope().tableRoot())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("object below");
    }

    @Test
    void historyUsesOnlyItsOwnOriginalS3Authority() {
        var jdbc = new org.postgresql.ds.PGSimpleDataSource();
        var declaration = new SourceCatalogDeclaration(root.deployment(), "paimon",
                Map.of("warehouse", "s3://bucket/lake"), Set.of("tenant"));
        var selected = new PaimonServingCatalog.Selected(publication(root, 1), null, declaration);
        var exact = PaimonSnapshotHistoryQualification.source(selected);
        assertThat(new JdbcPaimonServingCatalog(jdbc, root.deployment(), ignored -> true)
                .supportsSnapshotHistory(selected)).isFalse();

        var authority = new JdbcPaimonServingCatalog(jdbc, root.deployment(), ignored -> false, exact::equals);
        assertThat(authority.supportsSnapshotHistory(selected)).isTrue();
        assertThat(authority.supportsManifestMetadata(selected, MetadataTableKind.FILES)).isFalse();
        var files = PaimonSnapshotHistoryQualification.source(selected, MetadataTableKind.FILES);
        var manifestOwner = new JdbcPaimonServingCatalog(jdbc, root.deployment(), ignored -> false, files::equals);
        assertThat(manifestOwner.supportsManifestMetadata(selected, MetadataTableKind.FILES)).isTrue();
        assertThat(manifestOwner.supportsManifestMetadata(selected, MetadataTableKind.PARTITIONS)).isFalse();
        assertThat(manifestOwner.supportsSnapshotHistory(selected)).isFalse();
        var lookup = PaimonSnapshotHistoryQualification.lookupMorSource(selected);
        var reader = new JdbcPaimonServingCatalog(jdbc, root.deployment(), ignored -> false, lookup::equals);
        assertThat(reader.supportsLookupMorRead(selected)).isTrue();
        assertThat(reader.supportsSnapshotHistory(selected)).isFalse();
        assertThat(reader.supportsManifestMetadata(selected, MetadataTableKind.FILES)).isFalse();
        assertThat(authority.supportsLookupMorRead(selected)).isFalse();
        assertThat(manifestOwner.supportsLookupMorRead(selected)).isFalse();
        var domain = UUID.randomUUID().toString();
        assertThat(PaimonSnapshotHistoryQualification.cohort(lookup, "worker", domain))
                .startsWith("PAIMON211:S3:LOOKUP_MOR_READ_V1:")
                .isNotEqualTo(PaimonSnapshotHistoryQualification.cohort(exact, "worker", domain));
        var replacement = new JdbcPaimonServingCatalog(jdbc,
                new SourceCatalogDeployment("lake", "installed", 2), ignored -> false, ignored -> true);
        assertThat(replacement.supportsSnapshotHistory(selected)).isFalse();
        assertThat(replacement.supportsManifestMetadata(selected, MetadataTableKind.FILES)).isFalse();

        var oss = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                root.branch(), root.schema(), root.table(),
                new CatalogObjectMembership.Scope(HASH, "oss://bucket/lake/orders"),
                root.schemaId(), root.schemaFingerprint());
        var unqualified = new PaimonServingCatalog.Selected(publication(oss, 1), null, declaration);
        assertThat(reader.supportsLookupMorRead(unqualified)).isFalse();
        assertThat(authority.supportsSnapshotHistory(unqualified)).isFalse();
        assertThat(manifestOwner.supportsManifestMetadata(unqualified, MetadataTableKind.FILES)).isFalse();
    }

    @Test
    void validatesSuccessivePagesAgainstTheFrozenUpperPublication() {
        var first = publication(root, 1);
        var middle = publication(root, 2);
        var upper = publication(root, 3);
        assertThat(JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 2, List.of(first, middle)))
                .containsExactly(first, middle);
        assertThat(JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 2, 1, List.of(upper)))
                .containsExactly(upper);
        assertThat(JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 3, 0, List.of())).isEmpty();
    }

    @Test
    void allowsOneDeclaredAdditionButRejectsSchemaReversalOrSiblingReplacement() {
        var next = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                root.branch(), root.schema(), root.table(), root.scope(), 1, "b".repeat(64));
        var other = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                root.branch(), root.schema(), root.table(), root.scope(), 1, "c".repeat(64));
        var upper = publication(next, 3);
        var valid = List.of(publication(root, 1), publication(next, 2), upper);
        assertThat(JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 3, valid))
                .containsExactlyElementsOf(valid);
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 3,
                List.of(publication(next, 1), publication(root, 2), upper)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 3,
                List.of(publication(root, 1), publication(other, 2), upper)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusesGapOrDuplicateInsteadOfReturningPartialHistory() {
        var first = publication(root, 1);
        var upper = publication(root, 3);
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 2, List.of(first)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Incomplete");
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 2, List.of(first, upper)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("boundary");
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 2, List.of(first, first)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("boundary");
    }

    @Test
    void refusesAReplacementRevisionOrTableInsideTheWindow() {
        var upper = publication(root, 1);
        var other = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), UUID.randomUUID(),
                root.branch(), root.schema(), root.table(), root.scope(), root.schemaId(), root.schemaFingerprint());
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 1,
                List.of(publication(root, 1)))).isInstanceOf(IllegalStateException.class).hasMessageContaining("boundary");
        assertThatThrownBy(() -> JdbcPaimonAcceptedRequests.requireHistoryPage(upper, 0, 1,
                List.of(publication(other, 1)))).isInstanceOf(IllegalStateException.class).hasMessageContaining("boundary");
    }

    private static PaimonRetainedPublication publication(PaimonRetainedPublication.Root root, long id) {
        return new PaimonRetainedPublication(root, UUID.randomUUID(), id, HASH, HASH, HASH, 1);
    }
}
