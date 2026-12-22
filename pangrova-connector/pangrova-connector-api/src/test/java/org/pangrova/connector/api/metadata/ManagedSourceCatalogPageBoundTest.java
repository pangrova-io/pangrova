package org.pangrova.connector.api.metadata;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Every listing read is bounded; an unbounded or non-positive page is rejected, never truncated. */
class ManagedSourceCatalogPageBoundTest {

    @Test
    void acceptsEveryPageWithinTheDeclaredBound() {
        assertThat(ManagedSourceCatalog.requireListingPage(1)).isEqualTo(1);
        assertThat(ManagedSourceCatalog.requireListingPage(ManagedSourceCatalog.MAX_LISTING_PAGE))
                .isEqualTo(ManagedSourceCatalog.MAX_LISTING_PAGE);
    }

    @Test
    void rejectsNonPositiveAndOversizedPages() {
        assertThatThrownBy(() -> ManagedSourceCatalog.requireListingPage(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1.." + ManagedSourceCatalog.MAX_LISTING_PAGE);
        assertThatThrownBy(() -> ManagedSourceCatalog.requireListingPage(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ManagedSourceCatalog.requireListingPage(ManagedSourceCatalog.MAX_LISTING_PAGE + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
