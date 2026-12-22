package org.pangrova.protocol.index;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
import org.pangrova.indexing.api.evaluation.IndexEvalHint;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Encodes {@link IndexEvalHint} objects into typed v2 file split details.
 *
 * <p>Lives in pangrova-protocol because it bridges connector/indexing SPI types
 * (IndexEvalHint, IndexPredicate) with the canonical DataSplit and IndexEvalHintDetail.</p>
 */
public final class IndexEvalHintProtoCodec {

    private IndexEvalHintProtoCodec() {}

    /** Preserves the canonical split identity and attaches the applicable index hints. */
    public static DataSplit withHints(DataSplit split, SplitIndexEvalResult evalResult) {
        if (!evalResult.hasEvalHints()) return split;
        FileSplitDetail.Builder detail = DataSplitProtoCodec.fileDetail(split).toBuilder();
        if (detail.getIndexEvalHintsCount() != 0) {
            throw new IllegalArgumentException("Cannot replace previously bound index hints");
        }
        appendHints(split, detail, evalResult.evalHints());
        var bound = DataSplitProtoCodec.withFileDetail(split, detail.build());
        if (bound.hasExactSourceRevision()) ExactSourceReadContract.require(bound);
        return bound;
    }

    private static void appendHints(
            DataSplit split,
            FileSplitDetail.Builder builder,
            Map<String, List<IndexEvalHint>> evalHints) {
        for (var entry : evalHints.entrySet()) {
            String dataFilePath = entry.getKey();
            for (IndexEvalHint hint : entry.getValue()) {
                builder.addIndexEvalHints(toProto(split, hint, dataFilePath));
            }
        }
    }

    private static IndexEvalHintDetail toProto(DataSplit split, IndexEvalHint hint, String dataFilePath) {
        var builder = IndexEvalHintDetail.newBuilder()
                .setIndexId(hint.indexId())
                .setIndexType(hint.indexType().name())
                .setIndexFilePath(hint.indexFilePath())
                .setGeneration(hint.generation())
                .setIndexSizeBytes(hint.indexSizeBytes())
                .setIndexSha256(ByteString.copyFrom(HexFormat.of().parseHex(hint.checksum())))
                .setPredicate(IndexPredicateProtoConverter.toProto(hint.predicate()))
                .setDataFilePath(dataFilePath);
        if (hint.originalRevision().isPresent()) {
            var catalog = split.getCatalog();
            if (!split.hasExactSourceRevision() || !split.getOpaqueLocation().equals(dataFilePath)
                    || !hint.catalogIncarnation().equals(catalog.getCatalogIncarnationId())
                    || hint.catalogRevision() != catalog.getCatalogRevision()) {
                throw new IllegalArgumentException("Scalar index and original scan catalog do not match");
            }
            builder.setOriginalRevision(ObjectRevisionCodec.encode(hint.originalRevision().orElseThrow()))
                    .setIndexRootUri(indexRoot(hint.indexFilePath()));
        }
        return builder.build();
    }

    /** Strip the fixed layout suffix; the warehouse itself can contain a directory named v3. */
    private static String indexRoot(String path) {
        int end = path.length();
        for (int i = 0; i < 8; i++) {
            end = path.lastIndexOf('/', end - 1);
            if (end < 0) throw new IllegalArgumentException("Incomplete scalar index layout");
        }
        if (!path.startsWith("/v3/", end)) throw new IllegalArgumentException("Unknown scalar index layout");
        return path.substring(0, end);
    }

    /**
     * Extracts IndexEvalHint objects from a parsed SplitInfo proto.
     *
     * <p>Called by the worker to reconstruct hints from the proto wire format.
     * Returns an empty list if no hints are present.</p>
     *
     * @param splitInfo parsed SplitInfo proto message
     * @return list of reconstructed IndexEvalHint objects
     */
    public static List<IndexEvalHint> extractHints(DataSplit split) {
        FileSplitDetail detail = DataSplitProtoCodec.fileDetail(split);
        if (detail.getIndexEvalHintsCount() == 0) {
            return List.of();
        }
        if (split.hasExactSourceRevision()) ExactSourceReadContract.require(split);
        return detail.getIndexEvalHintsList().stream()
                .map(hint -> fromProto(split, hint))
                .toList();
    }

    private static IndexEvalHint fromProto(DataSplit split, IndexEvalHintDetail proto) {
        boolean remote = proto.hasOriginalRevision();
        if (remote != !proto.getIndexRootUri().isEmpty() || remote && !split.hasExactSourceRevision()) {
            throw new IllegalArgumentException("Unbound scalar object receipt");
        }
        return new IndexEvalHint(
                proto.getIndexId(),
                org.pangrova.indexing.api.enums.IndexType.valueOf(proto.getIndexType()),
                IndexPredicateProtoConverter.fromProto(proto.getPredicate()),
                proto.getIndexFilePath(),
                proto.getGeneration(),
                proto.getIndexSizeBytes(),
                HexFormat.of().formatHex(proto.getIndexSha256().toByteArray()),
                remote ? Optional.of(ObjectRevisionCodec.decode(proto.getOriginalRevision())) : Optional.empty(),
                remote ? split.getCatalog().getCatalogIncarnationId() : "",
                remote ? split.getCatalog().getCatalogRevision() : 0);
    }
}
