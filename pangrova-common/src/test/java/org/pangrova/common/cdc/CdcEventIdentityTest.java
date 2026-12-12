package org.pangrova.common.cdc;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CdcEventIdentityTest {
    @Test
    void canonicalSourcePositionsMatchTheIndependentNativeEventWriterVector() {
        var source = new CdcSourceIncarnation("fixture", "fixture-physical-source");
        var shard = CdcEventIdentity.shardId(source, "orders", 0);
        assertThat(shard.toString()).isEqualTo("967294a1-93b9-801f-81ae-1dbb76d29447");
        assertThat(shard.version()).isEqualTo(8);
        assertThat(shard.variant()).isEqualTo(2);
        assertThat(CdcEventIdentity.eventId(source, "orders", 0, 10, 0))
                .isEqualTo("fca10d5cd253f6fa4cca2cecfd0d439f1822c49df0356b891adaae37052ba567");
        assertThat(CdcEventIdentity.eventId(source, "orders", 0, 10, 1))
                .isEqualTo("88d8ba3dd96d3509976aa9a107599ed63c787b1d7b0cdf5c99aa8e9e1a4ffe98");
        assertThat(CdcEventIdentity.shardId(source, "orders", 1)).isNotEqualTo(shard);
        assertThat(CdcEventIdentity.shardId(new CdcSourceIncarnation("fixture", "next-source"), "orders", 0))
                .isNotEqualTo(shard);
    }
}
