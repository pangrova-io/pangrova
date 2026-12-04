package org.pangrova.coordinator.feature;

import com.google.protobuf.UnknownFieldSet;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.Context;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan.QualifiedFile;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.RequiredSubfields;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Controlled admitted-revision fixtures test the content identity, not live S3/OSS reads. */
class DatasetPhysicalSplitPlanTest {
    @TempDir Path warehouse;

    private static final String SHA = "a".repeat(64);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("iceberg").setCatalogRevision(1)
            .setCatalogIncarnationId("incarnation").setConfigurationFingerprint(
                    org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1})).build();

    @Test
    void stableAcceptedPlanPreservesOriginalTypedMembersInCanonicalOrder() {
        var route = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE, StorageType.S3,
                "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
        var first = ExactSourceReadContract.attachIceberg(split("s3", "a.parquet", false),
                route.exactRevision("a.parquet", "v1", 100), "s3://bucket/table");
        var second = ExactSourceReadContract.attachIceberg(split("s3", "b.parquet", false),
                route.exactRevision("b.parquet", "v2", 100), "s3://bucket/table");
        var hold = new org.pangrova.ai.control.feature.DatasetSourceHold(
                new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                        "lake.raw.source", "17", "ICEBERG", "table-uuid", "s3://bucket/table", SHA),
                Sha256Digests.sha256Hex(CATALOG.toByteArray()), "selection-id", "dataset-owner");
        var context = new DatasetStableScanPlan.Context(SHA, SHA, SHA, hold);
        var ordered = DatasetStableScanPlan.fromAcceptedSplits(context, List.of(first, second));
        var reordered = DatasetStableScanPlan.fromAcceptedSplits(context, List.of(second, first));
        assertThat(ordered.sha256()).isEqualTo(reordered.sha256());
        assertThat(ordered.members()).isEqualTo(reordered.members());
        assertThat(ordered.members()).extracting(DatasetStableScanPlan.Member::id).isSorted();
        assertThat(ordered.members()).extracting(DatasetStableScanPlan.Member::descriptor)
                .containsExactlyInAnyOrder(first, second);
        for (var member : ordered.members()) {
            var decoded = member.descriptor();
            assertThat(member.descriptor()).isEqualTo(decoded).isNotSameAs(decoded);
            assertThat(member.descriptorSha256()).isEqualTo(
                    reordered.members().stream().filter(other -> other.id().equals(member.id()))
                            .findFirst().orElseThrow().descriptorSha256());
        }
        assertThat(DatasetStableScanPlan.fromAcceptedSplits(context, List.of()).members()).isEmpty();
        assertThatThrownBy(() -> DatasetStableScanPlan.fromAcceptedSplits(context, List.of(first, first)))
                .hasMessageContaining("repeats");
    }

    @Test
    void resumesBoundedPagesOfTheOriginalMembersAfterReopeningTheIcebergScan() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "source"),
                    new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var files = List.of(writeIds(table, "a", 0, 11, -1, 13, 14),
                    writeIds(table, "b", 21, 0, 22), writeIds(table, "c", -1));
            var append = table.newAppend();
            files.forEach(append::appendFile);
            append.commit();
            var metadata = new IcebergMetadata(catalog, "lake");
            var session = SessionContextConverter.toConnectorSession(new QuerySession("stable-pages", Map.of(),
                    new UserIdentity("reader", java.util.Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture()),
                    "lake", "raw");
            var selected = metadata.bindRead(session, metadata.getTableHandle(session,
                    new SchemaTableName("raw", "source")));
            long snapshot = selected.snapshotId().orElseThrow();
            var relation = compile(selected);
            var root = "s3://bucket/table";
            var route = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE, StorageType.S3,
                    root, "https://storage.example.com", "region", Map.of(), Map.of());
            var hold = new org.pangrova.ai.control.feature.DatasetSourceHold(
                    new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source("lake.raw.source",
                            Long.toString(snapshot), "ICEBERG", "table-uuid", root, SHA),
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), selected.sourceIdentity(), "dataset-owner");
            var context = new DatasetStableScanPlan.Context(SHA, SHA, Sha256Digests.sha256Hex(relation.planBytes()),
                    hold);
            // Local official SDK owns rows/positions. Only the accepted S3 version receipt is a fixture.
            var descriptors = files.stream().map(file -> {
                String key = Path.of(java.net.URI.create(file.location()).getPath()).getFileName().toString();
                var candidate = split("s3", key, false, snapshot, file.fileSizeInBytes());
                return ExactSourceReadContract.attachIceberg(candidate,
                        route.exactRevision(key, "fixture-original", file.fileSizeInBytes()), root);
            }).toList();
            var first = DatasetStableScanPlan.fromAcceptedSplits(context, descriptors);
            var original = first.pages(relation);
            var cursor = original.beginning();
            table.newAppend().appendFile(writeIds(table, "later", 99)).commit();
            var oldRows = new java.util.HashMap<String, List<Long>>();
            var columns = new org.apache.iceberg.Schema(table.schema().findField("id"),
                    org.apache.iceberg.MetadataColumns.FILE_PATH, org.apache.iceberg.MetadataColumns.ROW_POSITION);
            try (var rows = org.apache.iceberg.data.IcebergGenerics.read(table).project(columns)
                    .where(org.apache.iceberg.expressions.Expressions.greaterThan("id", 0L))
                    .useSnapshot(snapshot).build()) {
                for (var row : rows) {
                    var key = Path.of(java.net.URI.create(row.getField("_file").toString()).getPath()).getFileName();
                    oldRows.computeIfAbsent(key.toString(), ignored -> new java.util.ArrayList<>())
                            .add((Long) row.getField("_pos"));
                }
            }
            assertThat(oldRows).containsOnlyKeys("a.parquet", "b.parquet");
            assertThat(oldRows.get("a.parquet")).containsExactly(1L, 3L, 4L);
            assertThat(oldRows.get("b.parquet")).containsExactly(0L, 2L);
            var reverse = new java.util.ArrayList<>(descriptors);
            java.util.Collections.reverse(reverse);
            var reopened = DatasetStableScanPlan.fromAcceptedSplits(context, reverse).pages(relation);
            var delivered = new java.util.ArrayList<String>();
            int pageCount = 0;
            var active = original;
            while (true) {
                var page = active.prepare(cursor, 2);
                if (page.isEmpty()) break;
                var next = page.orElseThrow();
                assertThat(++pageCount).isLessThanOrEqualTo(5);
                var source = next.member().descriptor();
                assertThat(descriptors).contains(source);
                var key = Path.of(java.net.URI.create(source.getOpaqueLocation()).getPath()).getFileName().toString();
                var fetch = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(next.planBytes())
                        .getRelations(0).getRoot().getInput().getFetch();
                long after = fetch.getInput().getSort().getInput().getFilter().getCondition().getScalarFunction()
                        .getArguments(1).getValue().getLiteral().getI64();
                assertThat(after).isEqualTo(cursor.afterExclusive());
                long limit = fetch.getCountExpr().getLiteral().getI64();
                assertThat(limit).isEqualTo(2);
                var positions = oldRows.getOrDefault(key, List.of()).stream().mapToLong(Long::longValue)
                        .filter(offset -> offset > after).sorted().limit(limit).toArray();
                for (long offset : positions) delivered.add(key + ":" + offset);
                cursor = next.afterDelivery(positions);
                if (active == original && cursor.afterExclusive() >= 0) {
                    // Reopen at an actual delivered row, not at the start or a member boundary.
                    var retried = reopened.prepare(cursor, 2).orElseThrow();
                    var uninterrupted = original.prepare(cursor, 2).orElseThrow();
                    assertThat(retried.member().descriptor()).isEqualTo(uninterrupted.member().descriptor());
                    assertThat(retried.planBytes()).containsExactly(uninterrupted.planBytes());
                    active = reopened;
                }
            }
            assertThat(active).isSameAs(reopened);
            assertThat(pageCount).isEqualTo(5);
            assertThat(delivered).containsExactlyInAnyOrder("a.parquet:1", "a.parquet:3", "a.parquet:4",
                    "b.parquet:0", "b.parquet:2");
            assertThat(first.pages(relation).prepare(cursor, 2)).isEmpty();
        }
    }

    private static org.apache.iceberg.DataFile writeIds(org.apache.iceberg.Table table, String name, long... values)
            throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + name + ".parquet")).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            for (long value : values) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", value);
                writer.write(row);
            }
        }
        return writer.toDataFile();
    }

    @Test
    void providerScopeAndAllCanonicalSplitBytesDefineStableMembership() {
        for (StorageType provider : List.of(StorageType.S3, StorageType.OSS)) {
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, provider,
                    scheme + "://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
            var context = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
            var a = new QualifiedFile(split(scheme, "a.parquet", false),
                    route.exactRevision("a.parquet", "v1", 100));
            var b = new QualifiedFile(split(scheme, "b.parquet", false),
                    route.exactRevision("b.parquet", "v1", 100));
            var first = DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, b));
            var reordered = new QualifiedFile(split(scheme, "a.parquet", true), a.revision());
            var second = DatasetPhysicalSplitPlan.prepare(context, route, List.of(b, reordered));
            assertThat(first.sha256()).isEqualTo(second.sha256());
            assertThat(first.members()).containsExactlyElementsOf(second.members());
            var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint(first.sha256(), first.members().get(0).id(), 99);
            assertThat(second.requireCheckpoint(checkpoint)).isEqualTo(first.members().get(0));

            assertThat(a.descriptor().hasExactSourceRevision()).isTrue();
            assertThat(a.descriptor().getSplitId()).startsWith(ExactSourceReadContract.ID_PREFIX);
            assertThat(ExactSourceReadContract.require(a.descriptor())).isEqualTo(a.revision());
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(a.descriptor()))
                    .hasMessageContaining("qualified version-aware Native reader");
            var replacement = route.exactRevision("a.parquet", "v2", 100);
            assertThatThrownBy(() -> new QualifiedFile(a.descriptor(), replacement))
                    .hasMessageContaining("cannot be replaced");
            var replaced = new QualifiedFile(split(scheme, "a.parquet", false), replacement);
            var changed = DatasetPhysicalSplitPlan.prepare(context, route, List.of(replaced, b));
            assertThatThrownBy(() -> changed.requireCheckpoint(checkpoint))
                    .hasMessageContaining("another Dataset plan");
            var detail = a.descriptor().getFileDetail().toBuilder()
                    .putRequiredSubfields("c", RequiredSubfields.newBuilder().addPaths("new").build());
            var physicalChanged = new QualifiedFile(
                    a.descriptor().toBuilder().setFileDetail(detail).build(), a.revision());
            assertThat(DatasetPhysicalSplitPlan.prepare(context, route, List.of(physicalChanged, b)).sha256())
                    .isNotEqualTo(first.sha256());
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, replaced)))
                    .hasMessageContaining("repeats");
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(new QualifiedFile(
                    a.descriptor().toBuilder().setLength(90).build(), a.revision()))))
                    .hasMessageContaining("whole object identity");
            var other = scheme + "://other-bucket/table/a.parquet";
            var wrongBucket = split(scheme, "a.parquet", false).toBuilder()
                    .setDataObjectId(other).setOpaqueLocation(other)
                    .setSplitId(DataSplitProtoCodec.stableSplitId("iceberg", "lake.raw.source", "17",
                            other, other, 0, 100)).build();
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(
                    context, route, List.of(new QualifiedFile(wrongBucket, a.revision()))))
                    .hasMessageContaining("physical split object");
            var unknown = UnknownFieldSet.newBuilder().addField(666, UnknownFieldSet.Field.newBuilder()
                    .addVarint(1).build()).build();
            var unsupported = a.descriptor().toBuilder().setFileDetail(
                    a.descriptor().getFileDetail().toBuilder().mergeUnknownFields(unknown)).build();
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(context, route, List.of(new QualifiedFile(
                    unsupported, a.revision())))).isInstanceOf(IllegalArgumentException.class);
            // A restored immutable commitment is not allowed to upgrade a legacy
            // path-only descriptor or overwrite a previously attached receipt.
            var legacy = split(scheme, "a.parquet", false);
            assertThatThrownBy(() -> new QualifiedFile(
                    GenerationSplit.of(legacy.getDataObjectId(), legacy.toByteArray()), a.revision()))
                    .hasMessageContaining("lacks its exact immutable object revision");
            assertThatThrownBy(() -> new QualifiedFile(a.encoded(), replacement))
                    .hasMessageContaining("differs from its retained revision");
            var stripped = a.descriptor().toBuilder().clearExactSourceRevision().build();
            assertThatThrownBy(() -> new QualifiedFile(
                    GenerationSplit.of(stripped.getDataObjectId(), stripped.toByteArray()), a.revision()))
                    .hasMessageContaining("lacks its exact immutable object revision");
            var wrongScope = ObjectLocation.forRoot("other-profile", provider, scheme + "://bucket/table",
                    "https://storage.example.com", "region", Map.of(), Map.of());
            var wrongContext = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), wrongScope.revisionScopeSha256());
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepare(wrongContext, wrongScope, List.of()))
                    .hasMessageContaining("ordinary exact source scope");
        }
    }

    @Test
    void boundedPreparationStopsBeforeEnumeratingOrResolvingRemainingReceipts() {
        var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.S3,
                "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
        var context = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
        var a = new QualifiedFile(split("s3", "a0.parquet", false), route.exactRevision("a0.parquet", "v1", 100));
        var b = new QualifiedFile(split("s3", "a1.parquet", false), route.exactRevision("a1.parquet", "v1", 100));
        long one = (long) a.encoded().canonicalSplitBase64().length() * Character.BYTES
                + a.revision().objectKey().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                + a.revision().versionId().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        var enumerated = new java.util.concurrent.atomic.AtomicInteger();
        var receipts = new java.util.concurrent.atomic.AtomicInteger();
        assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepareIncrementally(context, route, one, visitor -> {
            for (int i = 0; i < 10; i++) {
                String name = "a" + i + ".parquet";
                enumerated.incrementAndGet();
                visitor.accept((CanonicalConnectorSplit) () -> split("s3", name, false));
            }
        }, descriptor -> {
            receipts.incrementAndGet();
            return route.exactRevision(descriptor.getOpaqueLocation().substring("s3://bucket/table/".length()),
                    "v1", 100);
        })).hasMessageContaining("oversized");
        assertThat(enumerated).hasValue(2);
        assertThat(receipts).hasValue(2);
        var exact = DatasetPhysicalSplitPlan.prepareIncrementally(context, route, one * 2, visitor -> {
            visitor.accept((CanonicalConnectorSplit) () -> split("s3", "a1.parquet", false));
            visitor.accept((CanonicalConnectorSplit) () -> split("s3", "a0.parquet", false));
        }, descriptor -> route.exactRevision(
                descriptor.getOpaqueLocation().substring("s3://bucket/table/".length()), "v1", 100));
        var original = DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, b));
        assertThat(exact.sha256()).isEqualTo(original.sha256());
        assertThat(exact.members()).containsExactlyElementsOf(original.members());
    }

    @Test
    void partialQualificationOrCloseFailureCanNeverProduceAPlan() {
        var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.S3,
                "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
        var context = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
        var a = (CanonicalConnectorSplit) () -> split("s3", "a.parquet", false);
        var receipts = new java.util.concurrent.atomic.AtomicInteger();
        var close = new IllegalStateException("source close was not confirmed");
        assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepareIncrementally(context, route, 4096, visitor -> {
            visitor.accept(a);
            throw close;
        }, raw -> {
            receipts.incrementAndGet();
            return route.exactRevision("a.parquet", "v1", 100);
        })).isSameAs(close);
        assertThat(receipts).hasValue(1);

        // Even an incorrect internal enumerator which swallows a qualification
        // failure must not seal its already admitted prefix.
        assertThatThrownBy(() -> DatasetPhysicalSplitPlan.prepareIncrementally(context, route, 4096, visitor -> {
            visitor.accept(a);
            Throwable refused = org.assertj.core.api.Assertions.catchThrowable(() -> visitor.accept(a));
            assertThat(refused).hasMessageContaining("repeats");
        }, raw -> route.exactRevision("a.parquet", "v1", 100)))
                .hasMessageContaining("failed qualification");
    }

    @Test
    void exactCheckpointTokenReplaysTheSameMemberOrAdvancesOnlyAfterConfirmedExhaustion() {
        var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.S3,
                "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
        var context = new Context(SHA, SHA, SHA, "lake.raw.source", "17", "selection-id",
                Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
        var a = new QualifiedFile(split("s3", "a.parquet", false), route.exactRevision("a.parquet", "v1", 100));
        var b = new QualifiedFile(split("s3", "b.parquet", false), route.exactRevision("b.parquet", "v1", 100));
        var plan = DatasetPhysicalSplitPlan.prepare(context, route, List.of(b, a));
        var reopened = DatasetPhysicalSplitPlan.prepare(context, route, List.of(a, b));
        var start = plan.begin().orElseThrow();
        assertThat(start.confirmedPosition()).isEqualTo(-1);
        assertThat(start.exhausted()).isFalse();
        assertThat(start.memberId()).isEqualTo(plan.members().get(0).id());

        var partial = new DatasetPhysicalSplitPlan.Checkpoint(plan.sha256(), start.memberId(), 99);
        var restored = DatasetPhysicalSplitPlan.Checkpoint.fromToken(partial.token());
        assertThat(reopened.resume(restored)).contains(partial);
        var completed = new DatasetPhysicalSplitPlan.Checkpoint(plan.sha256(), start.memberId(), 99, true);
        var next = reopened.resume(DatasetPhysicalSplitPlan.Checkpoint.fromToken(completed.token())).orElseThrow();
        assertThat(next.memberId()).isEqualTo(plan.members().get(1).id());
        assertThat(next.confirmedPosition()).isEqualTo(-1);
        assertThat(next.exhausted()).isFalse();
        var emptyLast = new DatasetPhysicalSplitPlan.Checkpoint(plan.sha256(), next.memberId(), -1, true);
        assertThat(reopened.resume(DatasetPhysicalSplitPlan.Checkpoint.fromToken(emptyLast.token()))).isEmpty();
        assertThat(DatasetPhysicalSplitPlan.prepare(context, route, List.of()).begin()).isEmpty();
        var changedFile = new QualifiedFile(split("s3", "a.parquet", false),
                route.exactRevision("a.parquet", "v2", 100));
        var changed = DatasetPhysicalSplitPlan.prepare(context, route, List.of(changedFile, b));
        assertThatThrownBy(() -> changed.resume(restored)).hasMessageContaining("another Dataset plan");
        assertThatThrownBy(() -> plan.resume(new DatasetPhysicalSplitPlan.Checkpoint(
                plan.sha256(), SHA, -1, true))).hasMessageContaining("admitted member");
    }

    @Test
    void physicalCheckpointTokenRequiresExactCanonicalSigned64BitPositionAndExhaustedMarker() {
        String member = "b".repeat(64);
        String prefix = "physical-locator-checkpoint-v1:" + SHA + ":" + member + ":";
        var initial = new DatasetPhysicalSplitPlan.Checkpoint(SHA, member, -1);
        assertThat(initial.token()).isEqualTo(prefix + "-1:0");
        var last = new DatasetPhysicalSplitPlan.Checkpoint(SHA, member, Long.MAX_VALUE, true);
        assertThat(last.token()).isEqualTo(prefix + "9223372036854775807:1");
        assertThat(DatasetPhysicalSplitPlan.Checkpoint.fromToken(last.token())).isEqualTo(last);
        assertThat(DatasetPhysicalSplitPlan.Checkpoint.fromToken(prefix + "-1:1").exhausted()).isTrue();
        for (String invalid : List.of("+1:0", "01:0", "-0:0", "-2:0", "9223372036854775808:0",
                "1:true", "1:2", "1:0:", "1:0\n", "1", "1:00")) {
            assertThatThrownBy(() -> DatasetPhysicalSplitPlan.Checkpoint.fromToken(prefix + invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> DatasetPhysicalSplitPlan.Checkpoint.fromToken(
                prefix.replace(SHA, SHA.toUpperCase(java.util.Locale.ROOT)) + "1:0"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void actualIcebergHistoricalSelectorAndRealCompiledPlanMustMatchBeforePagePreparation() throws Exception {
        verifySelection(warehouse);
    }

    static void verifySelection(Path warehouse) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "source"),
                    new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                            table.location() + "/data/fixture.parquet"))
                    .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(PartitionSpec.unpartitioned()).build();
            try (writer) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", 7L);
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            table.refresh();
            var metadata = new IcebergMetadata(catalog, "lake");
            var session = SessionContextConverter.toConnectorSession(new QuerySession("fixture-read", Map.of(),
                    new UserIdentity("reader", java.util.Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture()),
                    "lake", "raw");
            var handle = metadata.getTableHandle(session, new SchemaTableName("raw", "source"));
            var exact = metadata.bindRead(session, handle);
            metadata.validateReadBinding(session, exact);
            var relation = compile(exact);
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.S3,
                    "s3://bucket/table", "https://storage.example.com", "region", Map.of(), Map.of());
            long snapshot = exact.snapshotId().orElseThrow();
            var context = new Context(SHA, SHA, Sha256Digests.sha256Hex(relation.planBytes()),
                    "lake.raw.source", Long.toString(snapshot), exact.sourceIdentity(),
                    Sha256Digests.sha256Hex(CATALOG.toByteArray()), route.revisionScopeSha256());
            // Exact object receipt remains a controlled fixture until the provider-native read is qualified.
            var descriptor = split("s3", "a.parquet", false, snapshot);
            var physical = DatasetPhysicalSplitPlan.prepare(context, route, List.of(
                    new QualifiedFile(descriptor, route.exactRevision("a.parquet", "v1", 100))));
            var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint(
                    physical.sha256(), physical.members().get(0).id(), 9);
            var page = physical.preparePage(checkpoint, relation, 3);
            var exactDescriptor = page.member().file().descriptor();
            assertThat(ExactSourceReadContract.require(exactDescriptor))
                    .isEqualTo(page.member().file().revision());
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(exactDescriptor))
                    .hasMessageContaining("qualified version-aware Native reader");
            var fetch = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(page.planBytes())
                    .getRelations(0).getRoot().getInput().getFetch();
            assertThat(fetch.getCountExpr().getLiteral().getI64()).isEqualTo(3);
            var complete = DatasetPhysicalSplitPlan.Checkpoint.fromToken(new DatasetPhysicalSplitPlan.Checkpoint(
                    physical.sha256(), checkpoint.memberId(), 9, true).token());
            assertThat(physical.resume(complete)).isEmpty();
            assertThatThrownBy(() -> physical.preparePage(complete, relation, 3)).hasMessageContaining("exhausted");
            table.newAppend().commit();
            var changed = metadata.bindRead(session,
                    metadata.getTableHandle(session, new SchemaTableName("raw", "source")));
            assertThatThrownBy(() -> physical.preparePage(checkpoint, compile(changed), 3))
                    .hasMessageContaining("differs");
        }
    }

    private static AuthorizedRelation compile(org.pangrova.connector.api.metadata.table.ConnectorReadSelection exact) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        schema.add("source", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).build();
            }
        });
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan("SELECT id FROM lake.raw.source WHERE id > 0").toPlannedQuery();
        return new AuthorizedRelation(plan.serializeValidated(compiler),
                List.of(new SplitSourceDescriptor("lake", "raw", "source", Constraint.EMPTY,
                        List.of("id"), Optional.of(exact))), plan.columnNames(), plan.queryOutputColumnTypeNames(),
                plan.effectivePlanDigest(), plan.isSplitIndependent(), Map.of(), Map.of(),
                plan.serializeAuthorizedStageGraph(compiler, 1));
    }

    private static DataSplit split(String scheme, String name, boolean reversed) {
        return split(scheme, name, reversed, 17);
    }

    private static DataSplit split(String scheme, String name, boolean reversed, long snapshot) {
        return split(scheme, name, reversed, snapshot, 100);
    }

    private static DataSplit split(String scheme, String name, boolean reversed, long snapshot, long length) {
        var uri = scheme + "://bucket/table/" + name;
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(snapshot).setDataFileSizeBytes(length));
        var paths = RequiredSubfields.newBuilder().addPaths("field").build();
        for (String key : reversed ? List.of("b", "a") : List.of("a", "b")) detail.putRequiredSubfields(key, paths);
        return DataSplit.newBuilder().setSplitId(DataSplitProtoCodec.stableSplitId("iceberg", "lake.raw.source",
                        Long.toString(snapshot), uri, uri, 0, length))
                .setConnectorId("iceberg").setSourceId("lake.raw.source")
                .setSourceSnapshot(Long.toString(snapshot)).setDataObjectId(uri).setOpaqueLocation(uri).setLength(length)
                .setCatalog(CATALOG).setFileDetail(detail).build();
    }
}
