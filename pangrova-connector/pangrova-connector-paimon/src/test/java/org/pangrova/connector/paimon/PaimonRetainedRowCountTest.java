package org.pangrova.connector.paimon;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonRetainedRowCountTest {
    @Test
    void exactAcceptedCountStreamsWithoutCollectingRows() throws IOException {
        var delivered = new ArrayList<Long>();
        PaimonCatalogAppendSession.readExactRows(List.<InternalRow>of(GenericRow.of(11L), GenericRow.of(29L)).iterator(),
                2, row -> delivered.add(row.getLong(0)));
        assertThat(delivered).containsExactly(11L, 29L);
        PaimonCatalogAppendSession.readExactRows(List.<InternalRow>of().iterator(), 0,
                row -> { throw new AssertionError("Unexpected empty snapshot row"); });
    }

    @Test
    void incompleteCountIsNotSuccessAndUnexpectedExtraRowIsNeverDelivered() {
        var delivered = new ArrayList<Long>();
        assertThatThrownBy(() -> PaimonCatalogAppendSession.readExactRows(
                List.<InternalRow>of(GenericRow.of(11L)).iterator(), 2, row -> delivered.add(row.getLong(0))))
                .isInstanceOf(IOException.class).hasMessageContaining("ended before");
        assertThat(delivered).containsExactly(11L);
        delivered.clear();
        assertThatThrownBy(() -> PaimonCatalogAppendSession.readExactRows(
                List.<InternalRow>of(GenericRow.of(11L), GenericRow.of(29L)).iterator(), 1,
                row -> delivered.add(row.getLong(0))))
                .isInstanceOf(IOException.class).hasMessageContaining("exceeds");
        assertThat(delivered).containsExactly(11L);
    }
}
