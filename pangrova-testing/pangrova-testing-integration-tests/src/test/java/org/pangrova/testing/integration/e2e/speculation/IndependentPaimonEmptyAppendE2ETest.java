package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original zero-row Worker completions must neither invent a native snapshot nor rewrite a predecessor. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonEmptyAppendE2ETest extends ContainerTestBase {
    private static final String NAME = "lake.db.docs";
    private static final SourceTableKey KEY = new SourceTableKey(ProcessSecurityAuthority.TENANT,
            new SchemaTableName("db", "docs"));

    @Test
    void emptyInsertKeepsOriginalNativeHeadBeforeAndAfterFirstPublication(@TempDir Path reports) throws Exception {
        String create="CREATE TABLE " + NAME + " (id BIGINT) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000')";
        PaimonProcessCatalogs.withFirstReadCatalog(reports,create,(processes, objects) -> {
            processes.command(create, ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            var declaration = catalog.initial(KEY).orElseThrow();
            var root = URI.create(declaration.root().scope().tableRoot());
            var before = versions(objects, root);

            var firstAttempt = empty(processes, declaration.revision());
            assertThat(catalog.initialForRead(KEY, declaration)).contains(declaration);
            assertThat(catalog.select(KEY, OptionalLong.empty())).isEmpty();
            assertThat(versions(objects, root)).isEqualTo(before);

            processes.command("INSERT INTO " + NAME + " VALUES (13)", ResultProtocol.GRPC_TLS);
            var published = catalog.select(KEY, OptionalLong.empty()).orElseThrow().publication();
            assertThat(published.snapshot()).isOne();
            var original = catalog.original(published);
            var publishedObjects = versions(objects, root);
            assertThat(publishedObjects).isNotEqualTo(before);
            var secondAttempt = empty(processes, published.revision());
            assertThat(secondAttempt).isNotEqualTo(firstAttempt);
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(catalog.select(KEY, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(published);
            assertThat(catalog.original(published)).isEqualTo(original);
            assertThat(catalog.rows(published)).singleElement()
                    .satisfies(row -> assertThat(row.getLong("id")).isEqualTo(13L));
            assertThat(versions(objects, root)).isEqualTo(publishedObjects);
        });
    }

    private static ByteString empty(IndependentLocalProcesses processes, UUID original) throws Exception {
        return empty(processes, original,
                "INSERT INTO " + NAME + " SELECT CAST(99 AS BIGINT) WHERE FALSE", false);
    }

    static ByteString empty(IndependentLocalProcesses processes, UUID original, String sql, boolean requireFixed)
            throws Exception {
        var write = processes.command(sql, ResultProtocol.GRPC_TLS);
        var fragments = new HashSet<ByteString>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            if (!write.queryId().equals(report.queryId()) || report.writeResult() == null) continue;
            // Managed INSERT sends exactly one original SDK receipt per winning task, not generic connector fragments.
            assertThat(report.writeResult().commitFragments()).isEmpty();
            var wire = report.writeResult().commitMetadata();
            assertThat(PaimonEmptyAppendReceipt.isEnvelope(wire)).isTrue();
            var receipt = PaimonEmptyAppendReceipt.decode(wire);
            assertThat(receipt.parentRevision()).isEqualTo(original);
            if (requireFixed) assertThat(receipt.fixed()).isTrue();
            assertThat(report.terminalEvidence()).isNotNull();
            assertThat(receipt.seal().getAttempt()).isEqualTo(report.terminalEvidence().report().getAttempt());
            fragments.add(ByteString.copyFrom(wire));
        }
        assertThat(fragments).as("the elected original empty Worker receipt").hasSize(1);
        return fragments.iterator().next();
    }

    private record Version(String key, String id, boolean deleted) {}

    private static Set<Version> versions(S3Client store, URI root) {
        var result = new HashSet<Version>();
        for (var page : store.listObjectVersionsPaginator(r -> r.bucket(root.getHost())
                .prefix(root.getRawPath().substring(1) + "/"))) {
            for (var item : page.versions()) result.add(new Version(item.key(), item.versionId(), false));
            for (var item : page.deleteMarkers()) result.add(new Version(item.key(), item.versionId(), true));
        }
        return Set.copyOf(result);
    }
}
