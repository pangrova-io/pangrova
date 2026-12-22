package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Passive verification of one dynamic complete-bucket SDK effect. This never commits or authorizes storage I/O. */
final class PaimonDynamicHashCompactionEffects {
    private PaimonDynamicHashCompactionEffects() {}

    static PaimonFixedPrimaryKeyCompaction.LogicalRows verify(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, PaimonCompactionGroupCodec.Inputs group,
            CommitMessage candidate, IOManager io, long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("Dynamic Paimon logical proof requires a row-size bound");
        var effect = inspect(table, parent, original, group, candidate, checkpoint);
        long maxRows = 0;
        for (var file : effect.compactBefore()) maxRows = Math.addExact(maxRows, file.rowCount());
        var oldRows = PaimonFixedPrimaryKeyCompaction.logical(table, parent.id(), group.partition(), group.bucket(),
                effect.compactBefore(), null, io, maxRows, maxRowBytes, checkpoint);
        var newRows = PaimonFixedPrimaryKeyCompaction.logical(table, parent.id(), group.partition(), group.bucket(),
                effect.compactAfter(), null, io, maxRows, maxRowBytes, checkpoint);
        if (!oldRows.equals(newRows)) {
            throw new IOException("Dynamic Paimon compact changed the original logical key state");
        }
        checkpoint.run();
        return oldRows;
    }

    static org.apache.paimon.io.CompactIncrement inspect(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, PaimonCompactionGroupCodec.Inputs group,
            CommitMessage candidate, Runnable checkpoint) throws IOException {
        var planned = PaimonDynamicHashBucketGroups.requireGroup(table, parent, original, group.bucket(),
                PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, checkpoint);
        if (group.totalBuckets() != -1 || !planned.partition().equals(group.partition())
                || !planned.files().equals(group.files())
                || !(candidate instanceof CommitMessageImpl message)
                || !message.newFilesIncrement().isEmpty() || message.bucket() != group.bucket()
                || !group.partition().equals(message.partition())
                || !Objects.equals(group.totalBuckets(), message.totalBuckets())
                || (message.checkFromSnapshot() != null && message.checkFromSnapshot() != parent.id())) {
            throw new IOException("Dynamic Paimon compact differs from its original layout or SDK owner");
        }
        var effect = message.compactIncrement();
        if (effect.compactAfter().isEmpty()
                || effect.compactAfter().size() > PaimonCompactionStageMessage.MAX_FILES
                || effect.compactBefore().size() != group.files().size() || !effect.changelogFiles().isEmpty()
                || !effect.newIndexFiles().isEmpty() || !effect.deletedIndexFiles().isEmpty()) {
            throw new IOException("Dynamic Paimon SDK effect may not change the original hash assignments");
        }
        if (!descriptors(table, planned, planned.files(), checkpoint)
                .equals(descriptors(table, planned, effect.compactBefore(), checkpoint))) {
            throw new IOException("Dynamic Paimon SDK before files do not cover the original complete bucket");
        }
        var after = descriptors(table, planned, effect.compactAfter(), checkpoint);
        if (after.keySet().stream().anyMatch(original.physical().dataFiles()::containsKey)) {
            throw new IOException("Dynamic Paimon SDK effects may not reuse any original data version");
        }
        return effect;
    }

    private static Map<String, DataFileMeta> descriptors(FileStoreTable table, PaimonCompactionInputGroup group,
            List<DataFileMeta> files, Runnable checkpoint) throws IOException {
        var result = new HashMap<String, DataFileMeta>();
        var route = table.store().pathFactory().createDataFilePathFactory(group.partition(), group.bucket());
        if (route.isExternalPath()) throw new IOException("Dynamic Paimon compact requires its original table route");
        for (var file : files) {
            checkpoint.run();
            if (!PaimonManifestClosure.localName(file.fileName()) || file.fileSize() <= 0 || file.rowCount() <= 0
                    || file.schemaId() != table.schema().id() || file.level() < 0 || file.firstRowId() != null
                    || file.externalPath().isPresent() || !file.extraFiles().isEmpty()
                    || !file.fileFormat().equalsIgnoreCase("parquet")) {
                throw new IOException("Dynamic Paimon compact has unsupported output layout");
            }
            var path = route.toPath(file);
            if (!PaimonManifestClosure.localPath(table, path)
                    || result.putIfAbsent(path.toString(), file.copyWithoutStats()) != null) {
                throw new IOException("Dynamic Paimon compact has duplicate or non-original routes");
            }
        }
        return result;
    }
}
