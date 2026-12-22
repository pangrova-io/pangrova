package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonRetainedMemberWindowTest {
    private static final String FIRST = "s3://warehouse/table/a";
    private static final String SECOND = "s3://warehouse/table/b";
    private static final String THIRD = "s3://warehouse/table/c";

    @Test
    void adjacentKeysUseOneWindowAndAJumpDoesNotRetainAnOldWindow() {
        var calls = new AtomicInteger();
        var lookup = new PaimonRetainedMemberWindow(uri -> {
            calls.incrementAndGet();
            return THIRD.equals(uri) ? List.of(receipt(THIRD)) : List.of(receipt(FIRST), receipt(SECOND));
        });
        assertThat(lookup.find(FIRST)).contains(receipt(FIRST));
        assertThat(lookup.find(SECOND)).contains(receipt(SECOND));
        assertThat(calls.get()).isOne();
        assertThat(lookup.find(THIRD)).contains(receipt(THIRD));
        assertThat(lookup.find(FIRST)).contains(receipt(FIRST));
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void rejectsIncompleteDuplicateAndOversizedWindows() {
        assertThat(new PaimonRetainedMemberWindow(uri -> List.of()).find(FIRST)).isEmpty();
        assertThatThrownBy(() -> new PaimonRetainedMemberWindow(uri -> List.of(receipt(SECOND))).find(FIRST))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("omitted");
        assertThatThrownBy(() -> new PaimonRetainedMemberWindow(uri ->
                List.of(receipt(FIRST), receipt(FIRST))).find(FIRST))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("duplicate");
        assertThatThrownBy(() -> new PaimonRetainedMemberWindow(uri -> java.util.Collections.nCopies(
                PaimonRetainedFileRead.MAX_BATCH + 1, receipt(FIRST))).find(FIRST))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("more than one window");
    }

    private static CatalogObjectMembership.Receipt receipt(String uri) {
        return new CatalogObjectMembership.Receipt("pinned-namespace", uri, "immutable-v1", 4096, "a".repeat(64));
    }
}
