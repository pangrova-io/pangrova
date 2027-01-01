package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.client.http.CatalogMetadataClient.ExtendedColumnDescription;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Data;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Fixture;
import org.pangrova.client.http.catalog.enums.CatalogFileStorage;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogFileMetadataFlightTest {
    private static final MetadataTableIdentifier TABLE = new MetadataTableIdentifier(List.of("lake", "raw"), "items");
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SQL = "DESCRIBE TABLE \"lake\".\"raw\".\"items\" EXTENDED";
    private static final List<String> COLUMNS = List.of("column_name", "data_type", "file_storage", "write_default");

    // Authoritative PangrovaTypeConverter FILE display shape, also used by DescribeExtendedSdkIntegrationTest.
    private static final String FILE_ROW = "ROW(uri VARCHAR,mime_type VARCHAR,size BIGINT,checksum VARCHAR,"
            + "created_at TIMESTAMP)";

    @Test
    void actualExtendedDescribePreservesTheParameterizedFileShapeAndExplicitStorageMarkers() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.extendedDescribeOverride = new Data(COLUMNS, List.of(
                    Arrays.asList("managed", FILE_ROW, "MANAGED", null),
                    Arrays.asList("external", FILE_ROW, "EXTERNAL", null),
                    Arrays.asList("ordinary", FILE_ROW, null, ""),
                    Arrays.asList("family_only", "STRUCT", "EXTERNAL", null)));
            try (var columns = client.catalogMetadata().describeTableExtended(TABLE, TIMEOUT)) {
                assertThat(columns.columns()).extracting(column -> column.name()).containsExactlyElementsOf(COLUMNS);
                assertThat(columns.next()).isTrue();
                var managed = columns.row();
                assertThat(managed).isEqualTo(new ExtendedColumnDescription("managed", FILE_ROW,
                        CatalogFileStorage.MANAGED, null));
                assertThat(columns.next()).isTrue();
                assertThat(columns.row()).isEqualTo(new ExtendedColumnDescription("external", FILE_ROW,
                        CatalogFileStorage.EXTERNAL, null));
                assertThat(columns.next()).isTrue();
                assertThat(columns.row()).isEqualTo(new ExtendedColumnDescription("ordinary", FILE_ROW, null, ""));
                assertThat(columns.next()).isTrue();
                assertThat(columns.row()).isEqualTo(new ExtendedColumnDescription("family_only", "STRUCT",
                        CatalogFileStorage.EXTERNAL, null));
                assertThat(columns.next()).isFalse();
                assertThat(columns.awaitDrained().drained()).isTrue();
                assertThat(managed.dataType()).isEqualTo(FILE_ROW);
            }
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    /** These raw spellings are not the exact canonical FILE display name, regardless of ROW grammar. */
    private static List<String> nonFileRows() {
        return List.of(
                "ROW(a INTEGER)",
                "ROW(a ARRAY(ROW(x DECIMAL(38,38))))",
                FILE_ROW.replace("size BIGINT", "size INTEGER"),
                FILE_ROW.replace("uri VARCHAR", "uri VARCHAR(12)"),
                FILE_ROW.replace("created_at TIMESTAMP", "created_at TIMESTAMP(6)"),
                FILE_ROW.toLowerCase(Locale.ROOT),
                " " + FILE_ROW,
                FILE_ROW.replace(",", ", "),
                "ROW(\"uri\" VARCHAR)",
                "ROW(a TIMESTAMP W\u0130TH TIME ZONE)",
                "ROW(a TIMESTAMP WITH T\u0130ME ZONE)",
                "ROW(\u0870 INTEGER)",
                "ROW(\uA7C0 INTEGER)");
    }

    @Test
    void unmarkedRowsKeepTheOriginalTextWithoutInferringFileStorage() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var declarations = nonFileRows();
            var data = new ArrayList<List<Object>>();
            for (int index = 0; index < declarations.size(); index++) {
                data.add(Arrays.asList("ordinary_" + index, declarations.get(index), null, ""));
            }
            fixture.extendedDescribeOverride = new Data(COLUMNS, data);
            try (var columns = client.catalogMetadata().describeTableExtended(TABLE, TIMEOUT)) {
                for (int index = 0; index < declarations.size(); index++) {
                    assertThat(columns.next()).isTrue();
                    assertThat(columns.row()).isEqualTo(new ExtendedColumnDescription("ordinary_" + index,
                            declarations.get(index), null, ""));
                }
                assertThat(columns.next()).isFalse();
                assertThat(columns.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    static Stream<Arguments> invalidFileDeclarations() {
        return Stream.concat(Stream.of(
                Arguments.of("MAP(VARCHAR,VARCHAR)", "MANAGED"),
                Arguments.of("BIGINT", "MANAGED"),
                Arguments.of("ROW(uri VARCHAR", "EXTERNAL"),
                Arguments.of("ROW(uri VARCHAR) trailing", "MANAGED"),
                Arguments.of("ROW(uri VARCHAR,uri VARCHAR)", "EXTERNAL"),
                Arguments.of("FILE", "MANAGED"),
                Arguments.of(FILE_ROW, "UNKNOWN")),
                nonFileRows().stream().map(declaration -> Arguments.of(declaration, "MANAGED")));
    }

    @ParameterizedTest
    @MethodSource("invalidFileDeclarations")
    void actualExtendedDescribeRejectsMalformedNonRowAndUnknownStorage(String declaration, String storage)
            throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.extendedDescribeOverride = new Data(COLUMNS,
                    List.of(Arrays.asList("media", declaration, storage, null)));
            try (var columns = client.catalogMetadata().describeTableExtended(TABLE, TIMEOUT)) {
                assertThatThrownBy(columns::next)
                        .isInstanceOfSatisfying(PangrovaClientException.class, failure ->
                                assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            }
            assertThat(fixture.sql).containsExactly(SQL);
            assertThat(fixture.cancellations).hasValue(1);
        }
    }
}
