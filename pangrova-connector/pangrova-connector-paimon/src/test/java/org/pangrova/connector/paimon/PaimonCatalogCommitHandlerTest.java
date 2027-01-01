package org.pangrova.connector.paimon;

import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.WRITE;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.head;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.request;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.verified;

class PaimonCatalogCommitHandlerTest {
    @Test
    void sdkIdentityIsNotAuthorityAndOnlyAPublisherDecisionReturnsFalse() throws IOException {
        var h = head("oss");
        var req = request(h, verified(h, "rev"), WRITE);
        var expected = new PaimonCatalogCommit("db", "docs", "main", h.tableId(), WRITE,
                PaimonSnapshotCommitPolicy.requestDigest(req), 1L, 1L);
        assertThat(PaimonCatalogCommitHandler.commit("db", "docs", text(JsonSerdeUtil.toJson(req)), actual -> {
            assertThat(actual).isEqualTo(expected);
            return false;
        }).isSuccess()).isFalse();
    }

    @Test
    void rejectsAmbiguousExtendedTruncatedOrUnboundedPayloadBeforePublication() {
        var h = head("s3");
        String good = JsonSerdeUtil.toJson(request(h, verified(h, "r"), WRITE));
        var calls = new AtomicInteger();
        for (String invalid : List.of(good + "{}", good.replaceFirst("\\{", "{\"future-field\":true,"),
                good.replaceFirst("\\{", "{\"tableId\":\"duplicate\","),
                good.substring(0, good.length() - 1), "[".repeat(40) + "]".repeat(40),
                "{\"numeric\":" + "9".repeat(10000) + "}",
                " ".repeat(PaimonCatalogProposal.MAX_WIRE_BYTES + 1))) {
            assertThatThrownBy(() -> PaimonCatalogCommitHandler.commit("db", "docs", text(invalid),
                    value -> calls.incrementAndGet() > 0)).isInstanceOf(Exception.class);
        }
        for (String wrong : List.of("docs$files", "docs$branch_dev", "docs$branch_main")) {
            assertThatThrownBy(() -> PaimonCatalogCommitHandler.commit("db", wrong, text(good),
                    value -> calls.incrementAndGet() > 0)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(calls.get()).isZero();
    }

    private static ByteArrayInputStream text(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }
}
