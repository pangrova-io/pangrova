package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.coordinator.indexing.PhysicalIndexColumnAuthority;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.evaluation.IndexEvalHint;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import org.pangrova.indexing.pruning.IndexPredicateAnalyzer;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;
import org.pangrova.planner.analysis.ScanPredicates;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.v2.DataSplit;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/** The first qualified indexed foreground query: one real i64 equality on the original one-file snapshot. */
record MetaScalarSelection(
        UUID id, int generation, long epoch, String field, long value, DataSplit split) {
    private static final String NAME = "[a-z_][a-z0-9_]{0,127}";
    private static final Pattern COUNT =
            Pattern.compile(
                    "(?i)^\\s*SELECT\\s+COUNT\\s*\\(\\s*\\*\\s*\\)"
                            + "\\s+FROM\\s+("
                            + NAME
                            + "\\."
                            + NAME
                            + "\\."
                            + NAME
                            + ")\\s+WHERE\\s+("
                            + NAME
                            + ")\\s*=\\s*(-?(?:0|[1-9][0-9]{0,18}))\\s*;?\\s*$");

    static Optional<EqualTo> predicate(String sql, ScanPredicates scan) {
        if (sql == null
                || sql.length() > 1024
                || scan.predicates().size() != 1
                || !(scan.predicates().get(0) instanceof EqualTo eq)
                || !(eq.value() instanceof Long || eq.value() instanceof Integer))
            return Optional.empty();
        var m = COUNT.matcher(sql);
        if (!m.matches()
                || !m.group(1).equals(scan.table().toString())
                || !m.group(2).equals(eq.column())) {
            return Optional.empty();
        }
        try {
            long value = Long.parseLong(m.group(3));
            return value == ((Number) eq.value()).longValue()
                    ? Optional.of(new EqualTo(eq.column(), value))
                    : Optional.empty();
        } catch (NumberFormatException invalid) {
            return Optional.empty();
        }
    }

    static Optional<MetaScalarSelection> select(
            CoordinatorMetaCatalogAuthority.Access access,
            IcebergInputReader.Target target,
            IcebergInputReader.Input input,
            SplitSourceDescriptor source,
            EqualTo eq,
            DataSplit base,
            long rows) {
        if (input.metadata().provider() != StorageType.S3
                || rows < 0
                || base.getFileDetail().getIndexEvalHintsCount() != 0
                || input.membershipSha256().isPresent()
                || input.signedRosterSha256().isEmpty()
                || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) {
            return Optional.empty();
        }
        var bound = source.readBinding().orElseThrow();
        var scope =
                new IndexAuthorityClient.Scope(
                        target.tenant(),
                        target.principal(),
                        target.authorizationRevision(),
                        target.catalog(),
                        target.incarnation(),
                        target.catalogRevision(),
                        target.schema(),
                        target.table());
        var selected =
                access.runtime().indexAuthority().read(scope, access.deadline(), access.workflow());
        if (!(selected instanceof IndexAuthorityClient.Directory directory)
                || !directory.tableUuid().equals(input.uuid())) {
            throw new SecurityException("Unconfirmed original index directory");
        }
        var fields = bound.schemaIdentity().orElseThrow().fields();
        var objects =
                new ObjectScope(
                        scope.tenant(),
                        scope.catalog(),
                        scope.schema(),
                        scope.incarnation(),
                        scope.catalogRevision());
        for (var row : directory.rows()) {
            if (row.activeRevision().isEmpty()
                    || !row.definition().snapshot().equals(input.snapshot())
                    || !row.definition().columns().equals(List.of(eq.column()))) continue;
            var publication =
                    new MetaScalarIndex(access.runtime())
                            .readActive(directory, row, access.deadline(), access.workflow());
            var manifest = publication.manifest();
            var descriptor = publication.descriptor();
            if (!IndexSchemaFingerprint.of(descriptor.columnNames(), fields)
                            .equals(descriptor.sourceSchemaFingerprint())
                    || !PhysicalIndexColumnAuthority.supports(bound, descriptor.columnNames())
                    || !manifest.scalarSourceAuthority()
                            .orElseThrow()
                            .ownerIdentity()
                            .equals(bound.physicalOwner().orElseThrow().identity())
                    || manifest.publicationEpoch() != row.activeRevision().orElseThrow()
                    || switch (descriptor.indexType()) {
                        case BLOOM_FILTER, HASH, BITMAP, BTREE -> false;
                        default -> true;
                    }) continue;
            var matching = new IndexPredicateAnalyzer().analyze(List.of(eq), List.of(descriptor));
            if (matching.size() != 1 || !matching.get(0).predicate().equals(eq)) continue;
            var selection =
                    new IndexFileSelection(
                            row.generation(),
                            Long.toString(input.snapshot().snapshotId()),
                            bound.sourceIdentity(),
                            descriptor.indexType(),
                            Optional.of(objects));
            var mapping = publication.select(selection, base.getOpaqueLocation());
            if (mapping.isEmpty()
                    || mapping.orElseThrow().rowCount() != rows
                    || mapping.orElseThrow().originalRevision().isEmpty()) continue;
            var m = mapping.orElseThrow();
            var hint =
                    new IndexEvalHint(
                            descriptor.indexId(),
                            descriptor.indexType(),
                            eq,
                            m.indexFilePath(),
                            row.generation(),
                            m.indexSizeBytes(),
                            m.checksum(),
                            m.originalRevision(),
                            scope.incarnation(),
                            scope.catalogRevision());
            var wire =
                    IndexEvalHintProtoCodec.withHints(
                            base,
                            new SplitIndexEvalResult(
                                    Map.of(), Map.of(m.dataFilePath(), List.of(hint))));
            access.requireLive();
            return Optional.of(
                    new MetaScalarSelection(
                            row.id(),
                            row.generation(),
                            manifest.publicationEpoch(),
                            eq.column(),
                            ((Number) eq.value()).longValue(),
                            wire));
        }
        return Optional.empty();
    }

    void requireSql(String sql) {
        var table = split.getSourceId().split("\\.", -1);
        if (table.length != 3
                || predicate(
                                sql,
                                new ScanPredicates(
                                        new org.pangrova.connector.api.metadata.table
                                                .QualifiedTableName(table[0], table[1], table[2]),
                                        List.of(new EqualTo(field, value))))
                        .isEmpty()) {
            throw new SecurityException("Scalar read differs from its original accepted predicate");
        }
    }
}
