/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.persistence.semantic.postgresql;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.semantic.api.exception.SemanticStoreException;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.publication.SemanticViewPublication;
import org.pangrova.semantic.api.version.SemanticViewStore;
import org.pangrova.semantic.api.enums.SemanticViewValidationState;
import org.pangrova.semantic.api.version.SemanticViewVersion;
import org.pangrova.semantic.api.version.SemanticViewVersionStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcSemanticViewStoreTest {

    private static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");
    private static final SemanticViewId VIEW =
            new SemanticViewId("tenant-a", "lake", "sales", "revenue");

    private JdbcSemanticViewStore store;

    @BeforeEach
    void setUp() throws Exception {
        var dataSource = SemanticPostgresContainer.migratedDataSource("semantic_view");
        store = new JdbcSemanticViewStore(dataSource);
    }

    @Test
    void storesImmutableVersionsAndPublishesWithCompareAndSet() {
        store.createVersion(version(1, SemanticViewValidationState.VALIDATED, null), false);
        store.createVersion(version(2, SemanticViewValidationState.INVALID, "unknown measure"), false);
        store.createVersion(version(3, SemanticViewValidationState.VALIDATED, null), false);

        assertThat(store.findVersion(VIEW, 1, SemanticViewStore.Purpose.CREATE).orElseThrow())
                .satisfies(stored -> {
                    assertThat(stored.id()).isEqualTo(VIEW);
                    assertThat(stored.version()).isEqualTo(1);
                    assertThat(stored.definitionJson()).contains("logicalTables", "orders");
                    assertThat(stored.validationState())
                            .isEqualTo(SemanticViewValidationState.VALIDATED);
                });
        assertThat(store.listVersions(VIEW))
                .extracting(SemanticViewVersion::version)
                .containsExactly(1L, 2L, 3L);

        assertThat(store.publishVersion(
                selected(1), OptionalLong.empty(), "release-owner", NOW.plusSeconds(1)))
                .hasValueSatisfying(publication -> {
                    assertThat(publication.activeVersion()).isEqualTo(1);
                    assertThat(publication.publicationEpoch()).isEqualTo(1);
                });
        assertThat(store.publishVersion(
                selected(3), OptionalLong.empty(), "racing-owner", NOW.plusSeconds(2)))
                .isEmpty();
        assertThat(store.publishVersion(
                selected(3), OptionalLong.of(99), "stale-owner", NOW.plusSeconds(2)))
                .isEmpty();

        assertThatThrownBy(() -> store.publishVersion(
                selected(2), OptionalLong.of(1), "release-owner", NOW.plusSeconds(2)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("invalid Semantic View");

        assertThat(store.publishVersion(
                selected(3), OptionalLong.of(1), "release-owner", NOW.plusSeconds(3)))
                .hasValueSatisfying(publication ->
                        assertThat(publication.publicationEpoch()).isEqualTo(2));
        assertThat(store.findActiveVersion(VIEW).orElseThrow())
                .satisfies(active -> {
                    assertThat(active.version()).isEqualTo(3);
                    assertThat(active.validationState())
                            .isEqualTo(SemanticViewValidationState.VALIDATED);
                });
        assertThat(store.findPublication(VIEW).orElseThrow())
                .satisfies(publication -> {
                    assertThat(publication.activeVersion()).isEqualTo(3);
                    assertThat(publication.publicationEpoch()).isEqualTo(2);
                    assertThat(publication.publishedBy()).isEqualTo("release-owner");
                });
        assertThat(store.listVersionStatuses("tenant-a", "lake", "sales", 10))
                .extracting(status -> List.of(
                        status.id().viewName(),
                        status.version(),
                        status.active(),
                        status.activeVersion().orElseThrow(),
                        status.publicationEpoch()))
                .containsExactly(
                        List.of("revenue", 3L, true, 3L, 2L),
                        List.of("revenue", 2L, false, 3L, 2L),
                        List.of("revenue", 1L, false, 3L, 2L));
    }

    @Test
    void statusProjectionPreservesMetadataWithoutLoadingDefinitions() {
        var largeContent = "abcdefghijklmnop".repeat(16_384);
        var first = "{\"definition\":\"" + largeContent + "\",\"version\":1}";
        var next = "{\"definition\":\"" + largeContent + "\",\"version\":2}";
        var invalid = "{\"definition\":\"" + largeContent + "\",\"version\":3}";
        var second = new SemanticViewId("tenant-a", "lake", "sales", "z-new-view");
        store.createVersion(new SemanticViewVersion(VIEW, 1, "semantic-owner", first,
                Sha256Digests.sha256Hex(first), SemanticViewValidationState.VALIDATED, null, NOW), false);
        store.createVersion(new SemanticViewVersion(VIEW, 2, "next-owner", next,
                Sha256Digests.sha256Hex(next), SemanticViewValidationState.VALIDATED, null, NOW.plusSeconds(2)), false);
        store.createVersion(new SemanticViewVersion(second, 1, "unpublished-owner", invalid,
                Sha256Digests.sha256Hex(invalid), SemanticViewValidationState.INVALID,
                "unknown measure", NOW.plusSeconds(3)), false);
        store.publishVersion(
                selected(2), OptionalLong.empty(), "release-owner", NOW.plusSeconds(4));

        var statuses = store.listVersionStatuses("tenant-a", "lake", "sales", 3);
        assertThat(statuses).hasSize(3);
        assertThat(statuses.get(0)).isEqualTo(new SemanticViewVersionStatus(
                VIEW, 2, "next-owner", SemanticViewValidationState.VALIDATED,
                NOW.plusSeconds(2), OptionalLong.of(2), 1));
        assertThat(statuses.get(1).active()).isFalse();
        assertThat(statuses.get(1).ownerPrincipal()).isEqualTo("semantic-owner");
        assertThat(statuses.get(2)).isEqualTo(new SemanticViewVersionStatus(
                second, 1, "unpublished-owner", SemanticViewValidationState.INVALID,
                NOW.plusSeconds(3), OptionalLong.empty(), 0));
        assertThat(store.listVersionStatuses("tenant-a", "lake", "sales", 2))
                .containsExactlyElementsOf(statuses.subList(0, 2));

        assertThat(store.findVersion(VIEW, 1, SemanticViewStore.Purpose.CREATE).orElseThrow().definitionJson())
                .contains(largeContent);
        assertThat(store.listVersions(VIEW)).hasSize(2);
    }

    @Test
    void publicationEpochPreventsAbaAndFencesConcurrentPublishers() throws Exception {
        store.createVersion(version(1, SemanticViewValidationState.VALIDATED, null), false);
        store.createVersion(version(3, SemanticViewValidationState.VALIDATED, null), false);
        store.createVersion(version(4, SemanticViewValidationState.VALIDATED, null), false);
        assertThat(store.publishVersion(
                selected(1), OptionalLong.empty(), "owner", NOW)).isPresent();
        assertThat(store.publishVersion(
                selected(3), OptionalLong.of(1), "owner", NOW.plusSeconds(1)))
                .get().extracting(SemanticViewPublication::publicationEpoch).isEqualTo(2L);
        assertThat(store.publishVersion(
                selected(1), OptionalLong.of(2), "owner", NOW.plusSeconds(2)))
                .get().extracting(SemanticViewPublication::publicationEpoch).isEqualTo(3L);
        assertThat(store.publishVersion(
                selected(4), OptionalLong.of(1), "stale", NOW.plusSeconds(3))).isEmpty();

        List<Optional<SemanticViewPublication>> results = racePublications(3);
        assertThat(results).filteredOn(Optional::isPresent).hasSize(1);
        assertThat(results.stream().flatMap(Optional::stream))
                .singleElement()
                .extracting(SemanticViewPublication::publicationEpoch)
                .isEqualTo(4L);
    }

    private List<Optional<SemanticViewPublication>> racePublications(
            long expectedEpoch) throws Exception {
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var executor = ManagedExecutorFactory.newFixedThreadPool(
                "semantic-publication-test", 2);
        try {
            var first = executor.submit(() -> publishAfterBarrier(
                    3, expectedEpoch, ready, start));
            var second = executor.submit(() -> publishAfterBarrier(
                    4, expectedEpoch, ready, start));
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            return List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    private Optional<SemanticViewPublication> publishAfterBarrier(
            long version, long expectedEpoch,
            CountDownLatch ready, CountDownLatch start) throws Exception {
        ready.countDown();
        assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
        return store.publishVersion(
                selected(version), OptionalLong.of(expectedEpoch),
                "publisher-" + version, NOW.plusSeconds(version));
    }

    @Test
    void duplicateVersionsFailAndTenantIdentityDoesNotLeak() {
        SemanticViewVersion version = version(
                1, SemanticViewValidationState.VALIDATED, null);
        store.createVersion(version, false);

        assertThatThrownBy(() -> store.createVersion(version, false))
                .isInstanceOf(SemanticStoreException.class);
        assertThat(store.findVersion(
                new SemanticViewId("tenant-b", "lake", "sales", "revenue"), 1, SemanticViewStore.Purpose.PUBLISH))
                .isEmpty();
    }

    private SemanticViewVersion selected(long version) {
        return store.findVersion(VIEW, version, SemanticViewStore.Purpose.PUBLISH).orElseThrow();
    }

    private static SemanticViewVersion version(
            long version,
            SemanticViewValidationState state,
            String validationMessage) {
        return new SemanticViewVersion(
                VIEW,
                version,
                "semantic-owner",
                "{\"logicalTables\":[\"orders\"],\"version\":" + version + "}",
                Long.toHexString(version).repeat(64).substring(0, 64),
                state,
                validationMessage,
                NOW.plusSeconds(version));
    }
}
