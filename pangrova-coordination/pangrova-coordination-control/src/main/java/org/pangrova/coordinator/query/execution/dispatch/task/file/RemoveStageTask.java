package org.pangrova.coordinator.query.execution.dispatch.task.file;

import org.pangrova.coordinator.query.execution.dispatch.task.file.enums.StageObjectOperation;
import java.util.ArrayList;
import java.util.List;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.access.FileDeletionClient;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.parser.api.ast.statement.RemoveStageStatement;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.object.FileDeleteCondition;
import org.pangrova.filesystem.api.object.FileStat;

/**
 * Executes {@code REMOVE @stage[/path] [PATTERN = 'regex']}.
 *
 * <p>The Coordinator issues one HEAD or LIST ticket and one delete ticket
 * per object, so provider credentials stay in the Worker and every removal is
 * authorized and audited against its exact path. The complete match set is
 * collected before the first delete: a listing failure must not leave a
 * half-removed prefix, and deleting cannot invalidate a page token of an
 * in-flight listing.</p>
 */
public final class RemoveStageTask implements MetadataTask<RemoveStageStatement> {

    private static final List<String> COLUMNS = List.of("name", "result");

    private final FileSpaceAccessService access;
    private final FileListingClient lister;
    private final FileDeletionClient deleter;

    public RemoveStageTask(FileSpaceAccessService access, FileListingClient lister,
            FileDeletionClient deleter) {
        this.access = access;
        this.lister = lister;
        this.deleter = deleter;
    }

    @Override
    public StatementResult execute(RemoveStageStatement statement,
            StatementExecutionContext context) {
        if (access == null || lister == null || deleter == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "REMOVE @stage requires an internal file-plane signing secret");
        }
        QualifiedTableName ref = FileSpaceTaskAuthority.resolve(statement.name(), context.session());
        UserIdentity user = FileSpaceTaskAuthority.requireUser(context.session());
        var selection = StageObjectSelection.select(access, lister, ref, user, statement.path().orElse(""),
                statement.directory(), statement.pattern(), StageObjectOperation.REMOVE);
        List<TypedRow> rows = new ArrayList<>(selection.files().size());
        for (FileStat file : selection.files()) {
            FileAccessGrant deletion = access.stageDelete(user, ref.catalog(), ref.schema(), ref.table(),
                    selection.source(), file.path());
            rows.add(row(ref, file.path(), remove(deletion, file)));
        }
        return new StatementResult(rows, COLUMNS, null, StatementCategory.MAINTENANCE);
    }

    /**
     * Deletes one listed object and reports the outcome. A per-file failure is
     * reported in the row instead of discarding the rows of the files that were
     * already removed.
     */
    private String remove(FileAccessGrant grant, FileStat file) {
        try {
            deleter.delete(grant, FileDeleteCondition.fromListing(file));
            return "removed";
        } catch (PangrovaException failure) {
            return "error: " + failure.getMessage();
        }
    }

    private static TypedRow row(QualifiedTableName ref, String path, String result) {
        TypedRow.Builder row = TypedRow.builder();
        row.putString("name", "@" + ref.catalog() + "." + ref.schema() + "." + ref.table()
                + "/" + path);
        row.putString("result", result);
        return row.build();
    }
}
