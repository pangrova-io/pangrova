package org.pangrova.coordinator.query.execution.dispatch.task.file;

import org.pangrova.coordinator.query.execution.dispatch.task.file.enums.StageObjectOperation;
import java.util.ArrayList;
import java.util.List;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.parser.api.ast.statement.ListStageStatement;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.object.FileStat;

/**
 * Executes {@code LIST @stage[/path]}; the Coordinator issues signed read tickets and the
 * Worker enumerates objects, so the Coordinator never lists provider storage directly.
 */
public final class ListStageTask implements MetadataTask<ListStageStatement> {

    private static final List<String> COLUMNS =
            List.of("name", "size", "md5", "last_modified");

    private final FileSpaceAccessService access;
    private final FileListingClient client;

    public ListStageTask(FileSpaceAccessService access, FileListingClient client) {
        this.access = access;
        this.client = client;
    }

    @Override
    public StatementResult execute(ListStageStatement statement,
            StatementExecutionContext context) {
        if (access == null || client == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "LIST @stage requires an internal file-plane signing secret");
        }
        QualifiedTableName ref = FileSpaceTaskAuthority.resolve(statement.name(), context.session());
        UserIdentity user = FileSpaceTaskAuthority.requireUser(context.session());
        var selection = StageObjectSelection.select(access, client, ref, user, statement.path().orElse(""),
                statement.directory(), statement.pattern(), StageObjectOperation.LIST);
        List<TypedRow> rows = new ArrayList<>(selection.files().size());
        for (FileStat file : selection.files()) rows.add(row(ref, file));
        return new StatementResult(rows, COLUMNS, null, StatementCategory.QUERY);
    }

    private static TypedRow row(QualifiedTableName ref, FileStat file) {
        TypedRow.Builder row = TypedRow.builder();
        row.putString("name", "@" + ref.catalog() + "." + ref.schema() + "." + ref.table()
                + "/" + file.path());
        row.putLong("size", file.size());
        row.putString("md5", file.md5());
        row.putString("last_modified", file.lastModified().toString());
        return row.build();
    }
}
