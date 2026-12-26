package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Data;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Fixture;
import org.pangrova.common.client.exception.PangrovaClientException;

import java.sql.Types;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogStorageProfileMetadataFlightTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SQL = "SHOW STORAGE PROFILES";
    private static final List<String> COLUMNS = List.of("name", "type", "bucket", "region", "endpoint");
    private static final List<String> FIRST = Arrays.asList("fixture-a", "S3", null, null, null);
    private static final List<String> SECOND = Arrays.asList("fixture-b", "GCS", "fixture-bucket", "",
            "https://storage.example.invalid");

    @Test
    void actualStorageProfileListingPreservesVisibleTextNullsAndNamedEmptySchema() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var catalog = client.catalogMetadata();
            fixture.storageProfilesOverride = new Data(COLUMNS, List.of(new java.util.ArrayList<>(FIRST), new java.util.ArrayList<>(SECOND)));
            try (var profiles = catalog.listStorageProfiles(TIMEOUT)) {
                assertThat(profiles.columns()).extracting(column -> column.name()).containsExactlyElementsOf(COLUMNS);
                assertThat(profiles.columns()).extracting(column -> column.sqlType())
                        .containsExactly(Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR);
                assertThat(profiles.next()).isTrue();
                var first = profiles.row();
                assertThat(first.values()).containsExactlyElementsOf(FIRST);
                assertThat(first.value("bucket")).isNull();
                assertThat(first.value("region")).isNull();
                assertThat(first.value("endpoint")).isNull();
                assertThat(profiles.next()).isTrue();
                assertThat(profiles.row().values()).containsExactlyElementsOf(SECOND);
                assertThat(profiles.row().value("region")).isEqualTo("");
                assertThat(profiles.next()).isFalse();
                assertThat(profiles.awaitDrained().drained()).isTrue();
                assertThat(first.value("name")).isEqualTo("fixture-a");
            }
            fixture.storageProfilesOverride = new Data(COLUMNS, List.of());
            try (var empty = catalog.listStorageProfiles(TIMEOUT)) {
                assertThat(empty.columns()).extracting(column -> column.name()).containsExactlyElementsOf(COLUMNS);
                assertThat(empty.columns()).extracting(column -> column.sqlType())
                        .containsExactly(Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly(SQL, SQL);
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    static Stream<List<String>> wrongSchemas() {
        return Stream.of(List.of("profile_name", "type", "bucket", "region", "endpoint"),
                List.of("name", "type", "region", "bucket", "endpoint"),
                List.of("name", "type", "bucket", "region"));
    }

    @ParameterizedTest
    @MethodSource("wrongSchemas")
    void storageProfileListingRejectsWrongNamedEmptySchemaWithoutFallback(List<String> columns) throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.storageProfilesOverride = new Data(columns, List.of());
            assertThatThrownBy(() -> client.catalogMetadata().listStorageProfiles(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void storageProfileListingRejectsWrongDeclaredTypeEvenIfEmpty() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.storageProfilesOverride = new Data(COLUMNS, List.of());
            fixture.wrongStorageProfileRegionType = true;
            assertThatThrownBy(() -> client.catalogMetadata().listStorageProfiles(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void storageProfileListingPreservesActualQueryFailureWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.storageProfilesOverride = new Data(COLUMNS, List.of());
            fixture.failNativeRelation = true;
            assertThatThrownBy(() -> client.catalogMetadata().listStorageProfiles(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_RELATION_UNAVAILABLE"));
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }
}
