package org.pangrova.client.cli;

import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetPhysicalMemberPage;
import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Physical member discovery never implies consumption. Each page returns a separate candidate. */
sealed interface DatasetPhysicalCommand {
    String MEMBER = "--dataset-member";
    String LIMIT = "--dataset-member-limit";
    String AFTER = "--dataset-member-after";
    String COLUMNS = "--dataset-columns";
    String OUTPUT = "--dataset-output";
    Set<String> OPTIONS = Set.of(MEMBER, LIMIT, AFTER);

    Object execute(DatasetClient client, Duration timeout) throws IOException;

    record Members(DatasetVersionId id, String manifestSha256, String planSha256, List<String> starts,
            String nextAfter) {
        public Members {
            starts = List.copyOf(starts);
        }
    }

    record Discover(DatasetVersionId id, DatasetPhysicalMemberPage.Cursor after, int limit)
            implements DatasetPhysicalCommand {
        @Override
        public Members execute(DatasetClient client, Duration timeout) {
            var status = client.versionStatus(id);
            var page = client.physicalMembers(status, after, limit, timeout);
            var starts = page.members().stream().map(DatasetPhysicalCheckpoint::token).toList();
            return new Members(id, status.manifestSha256(), page.planSha256(), starts,
                    page.next().isPresent() ? starts.get(starts.size() - 1) : null);
        }
    }

    record Checkpoint(DatasetVersionId id, String manifestSha256, String schemaSha256, List<String> columns,
            String token) {
        public Checkpoint {
            columns = List.copyOf(columns);
        }
    }

    record Receipt(DatasetVersionId id, String manifestSha256, String schemaSha256, List<String> columns,
            String planSha256, String memberId, long confirmedPosition, boolean exhausted, long observedRows,
            long bytes, String sha256, String checkpointSha256) {
        public Receipt {
            columns = List.copyOf(columns);
        }
    }

    record Page(DatasetVersionId id, DatasetPhysicalCheckpoint member, List<String> columns, int rows,
            Path output, Path input, Path candidate) implements DatasetPhysicalCommand {
        public Page {
            columns = List.copyOf(columns);
            if (columns.isEmpty() || columns.stream().distinct().count() != columns.size()) {
                throw new IllegalArgumentException("Physical Dataset page requires distinct selected columns");
            }
            if (input != null) input = LocalReceiptStore.absoluteFile(input);
            candidate = LocalReceiptStore.absoluteFile(candidate);
            DatasetPageCommand.requireDistinct(output, input, candidate);
        }

        @Override
        public Receipt execute(DatasetClient client, Duration timeout) throws IOException {
            var status = client.versionStatus(id);
            var start = restore(status);
            try (var data = new PrivateResultFile(output); var cursor = new PrivateResultFile(candidate)) {
                var page = client.exportPhysicalPageArrowIpc(status, start, columns, rows, data, timeout);
                var next = page.checkpoint();
                var file = data.seal();
                var progress = DatasetPageCommand.writeCandidate(cursor, encode(status, next));
                var receipt = new Receipt(id, status.manifestSha256(), status.schemaSha256(), columns,
                        next.planSha256(), next.memberId(), next.confirmedPosition(), next.exhausted(), page.rowCount(),
                        file.bytes(), file.sha256(), progress.sha256());
                data.publish();
                cursor.publish();
                return receipt;
            }
        }

        private String encode(DatasetVersionStatus status, DatasetPhysicalCheckpoint next) throws IOException {
            return JsonMapperFactory.writer().writeValueAsString(new Checkpoint(id, status.manifestSha256(),
                    status.schemaSha256(), columns, next.token()));
        }

        private DatasetPhysicalCheckpoint restore(DatasetVersionStatus status) throws IOException {
            if (input == null) return member;
            LocalReceiptStore.requirePrivate(input);
            String text = LocalReceiptStore.readExact(input, DatasetPageCommand.MAX_CHECKPOINT_BYTES);
            try {
                var reader = JsonMapperFactory.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
                var saved = reader.readTree(text);
                if (saved == null || !saved.isObject()) throw new IllegalArgumentException();
                var next = DatasetPhysicalCheckpoint.fromToken(saved.path("token").textValue());
                if (!next.exhausted() && next.planSha256().equals(member.planSha256())
                        && next.memberId().equals(member.memberId()) && next.confirmedPosition() >= 0
                        && reader.readTree(encode(status, next)).equals(saved)) {
                    return next;
                }
            } catch (IOException | IllegalArgumentException malformed) {
                throw new IllegalArgumentException("Invalid physical Dataset checkpoint");
            }
            throw new IllegalArgumentException("Physical checkpoint is exhausted or differs from the selection");
        }
    }

    static DatasetPhysicalCommand parse(Map<String, String> params) {
        String action = params.get("--dataset-action");
        if ("physical-members".equals(action)) {
            requireOptions(params, Set.of(LIMIT, AFTER, "--query-timeout"));
            DatasetPhysicalMemberPage.Cursor cursor = null;
            if (params.containsKey(AFTER)) {
                var after = start(params.get(AFTER));
                cursor = new DatasetPhysicalMemberPage.Cursor(after.planSha256(), after.memberId());
            }
            return new Discover(DatasetMetadataCommand.parseId(params), cursor,
                    limit(params.get(LIMIT), DatasetPhysicalMemberPage.MAX_MEMBERS));
        }
        if ("physical-page".equals(action)) {
            var allowed = new java.util.HashSet<>(DatasetPageCommand.OPTIONS);
            allowed.addAll(DatasetExportCommand.READ_OPTIONS);
            allowed.addAll(Set.of(MEMBER, COLUMNS, OUTPUT));
            requireOptions(params, allowed);
            return new Page(DatasetMetadataCommand.parseId(params), start(params.get(MEMBER)),
                    DatasetExportCommand.projection(params.get(COLUMNS)),
                    limit(params.get(DatasetPageCommand.LIMIT), DatasetPhysicalRead.MAX_PAGE_ROWS),
                    DatasetPageCommand.path(params, OUTPUT), params.containsKey(DatasetPageCommand.INPUT)
                            ? DatasetPageCommand.path(params, DatasetPageCommand.INPUT) : null,
                    DatasetPageCommand.path(params, DatasetPageCommand.OUTPUT));
        }
        if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
            throw new IllegalArgumentException("Physical member options require a physical Dataset action");
        }
        return null;
    }

    private static void requireOptions(Map<String, String> params, Set<String> allowed) {
        for (String option : params.keySet()) {
            if (!allowed.contains(option) && !DatasetMetadataCommand.OPTIONS.contains(option)
                    && !PangrovaCli.CONNECTION_OPTIONS.contains(option)) {
                throw new IllegalArgumentException("Physical Dataset action does not accept " + option);
            }
        }
    }

    private static int limit(String value, int bound) {
        var count = DatasetExportCommand.ordinal(value);
        if (count == null || count < 1 || count > bound) {
            throw new IllegalArgumentException("Invalid physical Dataset page limit");
        }
        return count.intValue();
    }

    private static DatasetPhysicalCheckpoint start(String value) {
        var start = DatasetPhysicalCheckpoint.fromToken(value);
        if (start.confirmedPosition() != -1 || start.exhausted()) {
            throw new IllegalArgumentException("A physical Dataset member start is required");
        }
        return start;
    }
}
