package org.pangrova.testing.integration.catalog;

import org.apache.paimon.Snapshot;
import org.pangrova.connector.paimon.PaimonRetainedPublicationTag;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original F21 data assertions, independent of the owner used to retrieve the already accepted objects. */
public final class PaimonOriginalPublicationData {
    private PaimonOriginalPublicationData() {}

    public static Snapshot verify(PaimonRetainedPublication current,
            List<CatalogObjectMembership.Receipt> objects, byte[] wire) {
        assertThat(CatalogObjectMembership.retained(current.root().scope(), objects.iterator())
                .digest(current.root().scope())).isEqualTo(current.membershipSha256());
        // This is the existing pure SDK receipt parser. It never creates or modifies a tag.
        var sdkSnapshot = PaimonRetainedPublicationTag.requireSnapshot(current, wire);
        assertThat(sdkSnapshot.id()).isEqualTo(current.snapshot());
        assertThat(sdkSnapshot.commitUser()).isEqualTo(current.fingerprint());
        var trailing = Arrays.copyOf(wire, wire.length + 1);
        trailing[wire.length] = ' ';
        assertThatThrownBy(() -> PaimonRetainedPublicationTag.requireSnapshot(current, trailing))
                .hasMessageContaining("Noncanonical");
        return sdkSnapshot;
    }
}
