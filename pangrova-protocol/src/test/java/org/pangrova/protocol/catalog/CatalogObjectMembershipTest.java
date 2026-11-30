package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogObjectMembershipTest {
    @Test
    void canonicalProtocolVectorsDistinguishTheProviderNamespaceAndVersion() {
        for (String provider : List.of("s3", "oss")) {
            var scope = new CatalogObjectMembership.Scope("route", provider + "://bucket/db/t");
            String uri = scope.tableRoot() + "/data";
            var selected = List.of(new CatalogObjectMembership.Required(uri, 4));
            var receipt = new CatalogObjectMembership.Receipt("route", uri, "v1", 4, Sha256Digests.sha256Hex("data"));
            String digest = CatalogObjectMembership.verify(scope, selected.iterator(), List.of(receipt).iterator())
                    .digest(scope);
            assertThat(digest).isEqualTo(provider.equals("s3")
                    ? "5ee1d74a72c0506020fb7201efdebdebfdf3467399c8af83881f24af8a178d12"
                    : "996450d2ec669991683b1465c9b3392f22a6def1daf38439435d1f22310bfde4");
            var wrongRoute = new CatalogObjectMembership.Scope("other-endpoint", scope.tableRoot());
            assertThatThrownBy(() -> CatalogObjectMembership.verify(wrongRoute, selected.iterator(),
                    List.of(receipt).iterator())).hasMessageContaining("namespace");
            var wrongSize = List.of(new CatalogObjectMembership.Required(uri, 5));
            assertThatThrownBy(() -> CatalogObjectMembership.verify(scope, wrongSize.iterator(),
                    List.of(receipt).iterator())).hasMessageContaining("does not match");
        }
    }

    @Test
    void authorityMustSelectEveryAcknowledgedVersionAndExactScope() {
        var scope = new CatalogObjectMembership.Scope("route", "oss://bucket/db/t");
        var other = new CatalogObjectMembership.Scope("route", "oss://bucket/db/t-elsewhere");
        var required = new CatalogObjectMembership.Required(scope.tableRoot() + "/data", -1);
        var receipt = new CatalogObjectMembership.Receipt("route", required.uri(), "v1", 4,
                Sha256Digests.sha256Hex("data"));
        var sealed = CatalogObjectMembership.verify(scope, List.of(required).iterator(), List.of(receipt).iterator());
        assertThatThrownBy(() -> sealed.digest(other)).hasMessageContaining("another namespace");
        assertThatThrownBy(() -> CatalogObjectMembership.verify(other, List.of(required).iterator(),
                List.of(receipt).iterator())).hasMessageContaining("outside");
        assertThatThrownBy(() -> CatalogObjectMembership.verify(scope, List.of(required).iterator(),
                List.<CatalogObjectMembership.Receipt>of().iterator())).hasMessageContaining("Missing");
    }
}
