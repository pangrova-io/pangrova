package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** An exact single-file full refresh. Neither a general SELECT nor a literal INSERT. */
@Internal
public final class MaterializationTaskContract {
    private static final String PRIVATE_SCHEMA = "__pangrova_materializations";
    private static final int PREFIX_BYTES = 4 + 32 + 32 + Long.BYTES;
    private static final UUID ZERO = new UUID(0, 0);
    public static final ByteString NATIVE_MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'M','N','F'});
    public static final ByteString DEPENDENCY_MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'M','D','W'});
    public static boolean isNativeApproval(ByteString approval){return approval.startsWith(NATIVE_MARKER)||approval.startsWith(DEPENDENCY_MARKER)||approval.startsWith(MaterializationIntervalTaskContract.MARKER);}

    private MaterializationTaskContract() {}

    /** Detect reserved names to exclude them from the ordinary writer, never to grant access. */
    public static boolean isPrivateOutput(TaskRequest task) {
        var write = task.getExecutionOptions().getWrite();
        for (String part : write.getTargetTable().toLowerCase(java.util.Locale.ROOT).split("[.]")) {
            if (part.equals(PRIVATE_SCHEMA) || part.startsWith("__pangrova_mat_") || part.startsWith("__pg_dt_")) {
                return true;
            }
        }
        return false;
    }

    /** Shape only. The Worker still requires the signed purpose, selected head and bound sink. */
    static boolean requireIfPrivate(TaskRequest task) {
        if (task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE || !isPrivateOutput(task)) {
            return false;
        }
        if(task.getSplitsList().stream().map(org.pangrova.protocol.v2.DataSplit::getSourceId).distinct().count()>1)
            MaterializationIntervalTaskContract.prefix(task);
        else if(task.getSplitsCount()>1||task.getSplitsCount()==1&&projectedShape(task))nativePrefix(task);else prefix(task);
        return true;
    }

    /** Original task allocation uses the same private shape dispatcher as the
     * transport. This is not admission or authority to access private data. */
    public static void requirePrivateShape(TaskRequest task){
        if(!requireIfPrivate(task))throw denied();
    }

    private static boolean projectedShape(TaskRequest task){
        var plan=ManagedReadPlan.parse(task.getSubstraitPlan());
        if(plan.getRelationsCount()!=1||!plan.getRelations(0).hasRoot())throw denied();
        var relation=plan.getRelations(0).getRoot().getInput();
        return relation.hasProject()||relation.hasFilter()||relation.hasAggregate()||relation.hasRead()
                &&(relation.getRead().hasFilter()||relation.getRead().getCommon().hasEmit());
    }

    private static void requireInput(TaskRequest task) {
        if (task.getSplitsCount() != 1 || task.getResourceGrant().getObjectStoreReadBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() <= 0) throw denied();
        var split = task.getSplits(0);
        var file = split.getFileDetail();
        if (file.getIceberg().getSnapshotId() <= 0 || file.getIceberg().getDeleteFilesCount() != 0
                || file.getFileFormat() != org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET
                || split.hasExternalIcebergRead()) throw denied();
    }

    /** Only the identity projection is admissible without a separately qualified expression plan. */
    public static ByteString prefix(TaskRequest task) {
        if (task.getSplitsCount()==0) return MaterializationEmptyTaskContract.prefix(task);
        requireInput(task);
        var split = task.getSplits(0);
        var envelope = LiteralInsertTask.envelope(task, "iceberg").toBuilder().addSplits(split).build();
        if (!envelope.equals(task)) throw denied();
        var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
        if (plan.getRelationsCount() != 1 || plan.getExtensionsCount() != 0 || plan.getExtensionUrnsCount() != 0
                || plan.hasAdvancedExtensions() || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var root = plan.getRelations(0).getRoot();
        var read = root.getInput().getRead();
        ManagedReadPlan.requireNamedTable(read, split.getSourceId());
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector();
        var names = deployment.getOutputHandle().getWriteColumnNamesList();
        String destination = candidate(task.getAttempt().getQueryOrJobId());
        if (names.isEmpty() || !names.equals(root.getNamesList()) || !names.equals(read.getBaseSchema().getNamesList())
                || read.getCommon().hasEmit() || !deployment.getCatalog().equals(split.getCatalog())
                || !String.join(".", deployment.getCatalog().getCatalogName(), PRIVATE_SCHEMA, destination)
                        .equals(write.getTargetTable())) {
            throw denied();
        }
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES)
                .put(SubmitTaskRequest.MATERIALIZATION_PREFIX.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(IcebergReadTaskContract.revision(split))
                .putLong(split.getFileDetail().getIceberg().getSnapshotId()).array());
    }

    public static String candidate(String execution) {
        return "__pangrova_mat_" + Sha256Digests.sha256Hex(execution).substring(0, 32);
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        selected(task, approval);
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Parse only for local comparisons. Meta independently checks the signature and both tables. */
    /** Same final plan/split shape, distinct actual Native membership authority. */
    public static ByteString nativePrefix(TaskRequest task){return nativePrefix(task,NATIVE_MARKER);}
    public static ByteString dependencyPrefix(TaskRequest task){return nativePrefix(task,DEPENDENCY_MARKER);}
    /** A published dependency always has an actual positive snapshot, even for an empty SDK roster. */
    public static ByteString dependencyPrefix(TaskRequest task, long snapshot) {
        if (snapshot <= 0) throw denied();
        if (task.getSplitsCount() != 0) {
            if (task.getSplits(0).getFileDetail().getIceberg().getSnapshotId() != snapshot) throw denied();
            return dependencyPrefix(task);
        }
        String source = MaterializationEmptyTaskContract.source(task);
        String catalog = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog().getCatalogName();
        if (!source.startsWith(catalog + "." + PRIVATE_SCHEMA + ".__pangrova_mat_")) throw denied();
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES).put(DEPENDENCY_MARKER.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(rosterDigest(0).digest()).putLong(snapshot).array());
    }

    private static long originalSnapshot(ByteString approval) {
        if (!approval.startsWith(DEPENDENCY_MARKER) || approval.size() < PREFIX_BYTES) throw denied();
        return approval.asReadOnlyByteBuffer().getLong(PREFIX_BYTES - Long.BYTES);
    }

    public static long dependencySnapshot(TaskRequest task, ByteString approval) {
        long snapshot = originalSnapshot(approval);
        if (!approval.startsWith(dependencyPrefix(task, snapshot))) throw denied();
        return snapshot;
    }

    public static ByteString emptyDependencyRoster(TaskRequest task, ByteString approval) {
        if (task.getSplitsCount() != 0) throw denied();
        dependencySnapshot(task, approval);
        return ByteString.copyFrom(rosterDigest(0).digest());
    }

    private static java.security.MessageDigest rosterDigest(int size) {
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-MATERIALIZATION-NATIVE-ROSTER-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        digest.update(ByteBuffer.allocate(4).putInt(size).array());
        return digest;
    }

    private static ByteString nativePrefix(TaskRequest task,ByteString marker) {
        var roster=nativeRosterDigest(task,marker.equals(DEPENDENCY_MARKER));
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES).put(marker.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray()).put(roster.toByteArray())
                .putLong(task.getSplits(0).getFileDetail().getIceberg().getSnapshotId()).array());
    }

    /** Every physical member of one original Native snapshot belongs to the one signed external-write task. */
    public static ByteString nativeRosterDigest(TaskRequest task){return nativeRosterDigest(task,false);}
    private static ByteString nativeRosterDigest(TaskRequest task,boolean dependencyIdentityOnly) {
        int n=task.getSplitsCount();
        if(n<1||n>512||task.getResourceGrant().getObjectStoreReadBytes()<=0
                ||task.getResourceGrant().getObjectStoreWriteBytes()<=0
                ||!LiteralInsertTask.envelope(task,"iceberg").toBuilder().addAllSplits(task.getSplitsList()).build().equals(task))throw denied();
        var first=task.getSplits(0);
        var snapshot=first.getFileDetail().getIceberg().getSnapshotId();
        var root=first.getIcebergExactTableRoot();
        var scope=org.pangrova.protocol.source.ExactSourceReadContract.require(first).scopeSha256();
        var ids=new java.util.HashSet<String>();
        var members=new java.util.HashSet<String>();
        var digest=rosterDigest(n);
        for(var split:task.getSplitsList()){
            var file=split.getFileDetail();
            var exact=org.pangrova.protocol.source.ExactSourceReadContract.require(split);
            if(snapshot<=0||file.getIceberg().getSnapshotId()!=snapshot||!split.getSourceId().equals(first.getSourceId())
                    ||!split.getCatalog().equals(first.getCatalog())||!split.getIcebergExactTableRoot().equals(root)
                    ||!exact.scopeSha256().equals(scope)||split.getStartOffset()!=0||split.getLength()!=exact.sizeBytes()
                    ||file.getFileFormat()!=org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET
                    ||file.getIceberg().getDeleteFilesCount()!=0||split.hasExternalIcebergRead()
                    ||!ids.add(split.getSplitId())||!members.add(split.getOpaqueLocation()))throw denied();
            var bytes=split.toByteArray();
            digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());digest.update(bytes);
        }
        var shape=MaterializationFullPlan.inspect(task);
        if(dependencyIdentityOnly&&!shape.directIdentity())throw denied();
        var write=task.getExecutionOptions().getWrite();
        var deployment=write.getOutputBinding().getConnector();
        var fields=shape.physicalFields();
        if(task.getSplitsList().stream().anyMatch(split->!validIdentityPartitions(split,fields))
                ||!deployment.getCatalog().equals(first.getCatalog())
                ||!String.join(".",deployment.getCatalog().getCatalogName(),PRIVATE_SCHEMA,
                        candidate(task.getAttempt().getQueryOrJobId())).equals(write.getTargetTable()))throw denied();
        return ByteString.copyFrom(digest.digest());
    }

    /** Shape only. The qualified Worker independently obtains exactly these
     * identity partition constants from the original SDK manifest. */
    static boolean validIdentityPartitions(org.pangrova.protocol.v2.DataSplit split,java.util.List<String> names){
        if(split.getPartitionValuesCount()>32)return false;
        var seen=new java.util.HashSet<String>();
        return split.getPartitionValuesList().stream().allMatch(value->names.contains(value.getColumnName())
                &&seen.add(value.getColumnName())&&!value.getColumnName().isBlank()&&value.getValue().hasStringValue()
                &&value.getValue().getStringValue().length()<=4096&&value.getUnknownFields().asMap().isEmpty());
    }

    private static boolean privateSource(String name) {
        return name.toLowerCase(java.util.Locale.ROOT).contains("." + PRIVATE_SCHEMA + ".");
    }

    public static boolean isApproval(ByteString approval) {
        return approval.startsWith(SubmitTaskRequest.MATERIALIZATION_PREFIX)
                || approval.startsWith(MaterializationEmptyTaskContract.MARKER) || isNativeApproval(approval);
    }

    public static IcebergWriteTaskContract.Target selected(TaskRequest task, ByteString approval) {
        if (approval.startsWith(MaterializationEmptyTaskContract.MARKER)) {
            var empty = MaterializationEmptyTaskContract.selected(task, approval);
            if (privateSource(empty.source())) throw denied();
            return empty.output();
        }
        if(approval.startsWith(MaterializationIntervalTaskContract.MARKER)){
            var interval=MaterializationIntervalTaskContract.selected(task,approval);
            return new IcebergWriteTaskContract.Target(interval.outputTable(),-1,PRIVATE_SCHEMA,candidate(task.getAttempt().getQueryOrJobId()));
        }
        var expected=approval.startsWith(DEPENDENCY_MARKER)
                ? dependencyPrefix(task, originalSnapshot(approval))
                : approval.startsWith(NATIVE_MARKER) ? nativePrefix(task) : prefix(task);
        if (!approval.startsWith(expected) || approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES
                || approval.size() < PREFIX_BYTES + 5 * Long.BYTES + 64) throw denied();
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(PREFIX_BYTES);
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector().getCatalog();
        String sourceName = task.getSplitsCount() == 0
                ? MaterializationEmptyTaskContract.source(task) : task.getSplits(0).getSourceId();
        if (privateSource(sourceName) != approval.startsWith(DEPENDENCY_MARKER)) throw denied();
        long authorization = bytes.getLong();
        long revision = bytes.getLong();
        var source = new UUID(bytes.getLong(), bytes.getLong());
        long head = bytes.getLong();
        digest(bytes);
        digest(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        String name = String.join(".", catalog, text(bytes), text(bytes));
        if (bytes.remaining() < 16) throw denied();
        var target = new UUID(bytes.getLong(), bytes.getLong());
        digest(bytes);
        var binding = digest(bytes);
        digest(bytes);
        if(approval.startsWith(DEPENDENCY_MARKER))readDependency(bytes);
        var security = task.getSecurity();
        if (authorization <= 0 || head <= 0 || source.equals(ZERO) || target.equals(ZERO) || source.equals(target)) {
            throw denied();
        }
        if (revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId()) || !name.equals(sourceName)
                || !binding.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(security.getTenantId()) || !text(bytes).equals(security.getPrincipal())
                || bytes.remaining() <= 32) {
            throw denied();
        }
        return new IcebergWriteTaskContract.Target(target, -1, PRIVATE_SCHEMA,
                candidate(task.getAttempt().getQueryOrJobId()));
    }

    public record NativeInput(UUID uuid,long headRevision,ByteString headSha256,ByteString membershipSha256) {}

    /** Source identity/commitment from the already signed native subpurpose. */
    public static NativeInput nativeInput(TaskRequest task,ByteString approval) {
        if(!approval.startsWith(NATIVE_MARKER)&&!approval.startsWith(DEPENDENCY_MARKER))throw denied();
        selected(task,approval);
        var b=approval.asReadOnlyByteBuffer();
        b.position(PREFIX_BYTES);
        b.getLong();b.getLong();
        var id=new UUID(b.getLong(),b.getLong());
        long head=b.getLong();
        return new NativeInput(id,head,digest(b),digest(b));
    }

    public record DependencyInput(ByteString readerIntentSha256,long pinRevision,long publicationRevision,ByteString fieldsSha256){}
    private static DependencyInput readDependency(ByteBuffer bytes){
        var identity=digest(bytes);if(bytes.remaining()<16)throw denied();
        long pin=bytes.getLong(),publication=bytes.getLong();var fields=digest(bytes);
        if(publication<=0||pin<=publication)throw denied();return new DependencyInput(identity,pin,publication,fields);
    }
    /** Parse only the dedicated writer extension, never a normal MNF or MRD approval. */
    public static DependencyInput dependencyInput(TaskRequest task,ByteString approval){
        if(!approval.startsWith(DEPENDENCY_MARKER))throw denied();selected(task,approval);
        var b=approval.asReadOnlyByteBuffer();b.position(PREFIX_BYTES);b.getLong();b.getLong();b.getLong();b.getLong();b.getLong();
        digest(b);digest(b);text(b);text(b);text(b);text(b);b.getLong();b.getLong();digest(b);digest(b);digest(b);return readDependency(b);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one original managed materialization projection");
    }
}
