package org.pangrova.persistence.catalog.postgresql.source;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcPaimonHistoryPageTest {
    private static final String HASH = "a".repeat(64);
    private final PaimonRetainedPublication.Root root = new PaimonRetainedPublication.Root(
            new SourceCatalogDeployment("lake", "installed", 1), "tenant", UUID.randomUUID(),
            "main", "db", "orders", new CatalogObjectMembership.Scope(HASH, "s3://bucket/lake/orders"), 0, HASH);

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
