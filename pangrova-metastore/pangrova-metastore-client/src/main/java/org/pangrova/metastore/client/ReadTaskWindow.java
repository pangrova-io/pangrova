package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.catalog.WorkerTerminalTaskReports;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowCloseEmptyAction;
import org.pangrova.protocol.meta.v1.TaskWindowCompleteAction;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowWorker;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowInterval;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOpenAction;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReserveAction;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.SourceSnapshotReport;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.function.Function;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.sha256;

/** Exact single-output window for an already selected task admission. */
@Internal
public final class ReadTaskWindow {
    /** Distinct window identities prevent a literal read from authorizing a split. */
    public static final class Source {
        public static final Source EMBEDDING = new Source(null, "embedding-output/v1");
        public static final Source DATASET_SNAPSHOT_SCAN = new Source(null,"dataset-ordinary-snapshot/v1");
        public static final Source DATASET_BLOB_FLIGHT = new Source(null, "dataset-blob-flight/v1");
        public static final Source TABLE_FREE = new Source(null, "table-free-output/v1");
        public static Source paimonDelete(PaimonCatalogClient.Schema row, String acceptance, TaskRequest task,org.pangrova.protocol.catalog.PaimonMutationActions actions) {
            return new Source(task.getSplitsList(), PaimonDeleteWindow.identity(row, acceptance, task,actions), ByteString.EMPTY);
        }
        boolean originalPaimonMutation() { return PaimonDeleteWindow.matches(window); }
        private static final Source PAIMON_INSERT = new Source(null, "paimon-insert-output/v1");
        private static final Source INSERT = new Source(null, "iceberg-insert-output/v1");

        private static final String MATERIALIZATION = "materialization-output/v1";
        private static final ByteString DEPENDENCY = TaskWindowCompletion.DEPENDENCY_PREFIX;
        private static final ByteString EMPTY_DEPENDENCY = TaskWindowCompletion.EMPTY_DEPENDENCY_PREFIX;
        private static final ByteString DEPENDENCY_MAGIC = ByteString.copyFromUtf8("MDW1");
        private static final ByteString INTERVAL = TaskWindowCompletion.INTERVAL_PREFIX;
        private static final ByteString INTERVAL_MAGIC=ByteString.copyFromUtf8("MIV1");
        private static final ByteString NATIVE_FULL = TaskWindowCompletion.NATIVE_FULL_PREFIX;
        private static final ByteString EMPTY_FULL = TaskWindowCompletion.EMPTY_FULL_PREFIX;
        private static final ByteString NATIVE_FULL_MAGIC=ByteString.copyFromUtf8("MNF1");
        private static final ByteString EMPTY_FULL_MAGIC=ByteString.copyFromUtf8("MAE1");

        private final DataSplit split;
        private final java.util.List<String> roster;
        private final TaskRequest event;
        private final ByteString window;
        private final boolean compaction;
        private final ByteString dependencyApproval;
        private final java.util.List<SourceSnapshotReport> intervalReports;

        /** A distinct external-write group in the table maintenance run. */
        public static Source compaction(CompactionWindow group) {
            return new Source(group);
        }

        private Source(CompactionWindow group) {
            this.split = null;
            this.roster = java.util.List.of();
            this.event = null;
            this.window = group.id();
            this.compaction = true;
            this.dependencyApproval = ByteString.EMPTY;
            this.intervalReports = java.util.List.of();
        }

        /** A write reserves an external effect. An uncertain dispatch must never become a pure retry. */
        public static Source icebergInsert() {
            return INSERT;
        }

        /** Same single external-write window as ordinary INSERT. Save the complete issued roster, not just the task id. */
        public static Source partitionedIcebergInsert(org.pangrova.protocol.catalog.IcebergIssuedWrite allocation) {
            var nativeRoster=allocation.identityPartitions().orElseThrow().encode();
            var seal=allocation.canonicalSeal();
            try(var bytes=new java.io.ByteArrayOutputStream();var out=new java.io.DataOutputStream(bytes)) {
                out.writeInt(0x50495057); // PIPW, partitioned Iceberg physical write inventory.
                out.writeInt(seal.length);out.write(seal);
                out.write(java.util.HexFormat.of().parseHex(allocation.allocationSha256()));
                out.writeInt(nativeRoster.length);out.write(nativeRoster);
                var paths=allocation.uris();out.writeInt(paths.size());
                for(var original:paths) {
                    byte[] path=original.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    if(path.length<1 || path.length>8192 || bytes.size()+4+path.length>65536)
                        throw new IllegalArgumentException("Original Iceberg write roster exceeds its durable window bound");
                    out.writeInt(path.length);out.write(path);
                }
                return new Source(INSERT,ByteString.copyFrom(bytes.toByteArray()),true);
            }catch(java.io.IOException impossible){throw new IllegalStateException(impossible);}
        }

        private boolean partitionedIcebergInsert() { return window.equals(INSERT.window) && !dependencyApproval.isEmpty(); }
        public ByteString partitionSelection(TaskAdmissionSealRequest original) {
            return partitionedIcebergInsert()
                    ? org.pangrova.protocol.catalog.IcebergWriteTaskContract.partitionInventoryExtension(rosterBody(original))
                    : ByteString.EMPTY;
        }
        public boolean samePartitionInventory(Source other) {
            return !partitionedIcebergInsert() && !other.partitionedIcebergInsert()
                    || partitionedIcebergInsert() && other.partitionedIcebergInsert() && dependencyApproval.equals(other.dependencyApproval);
        }

        public static Source paimonInsert() {
            return PAIMON_INSERT;
        }

        /** An independent external-write window bound to the complete CDC admission seal. */
        public static Source icebergCdc(TaskRequest task) {
            var original = MetaWireCodec.snapshot(task, TaskRequest.parser());
            org.pangrova.protocol.catalog.IcebergCdcAdmission.prefix(original);
            return new Source(original);
        }

        /** One immutable CDC request owns all fragments staged under its original seal. */
        public static Source realtimeEvent(TaskRequest task) {
            var original = MetaWireCodec.snapshot(task, TaskRequest.parser());
            RealtimeEventTaskContract.inventory(original);
            return new Source(original);
        }

        /** One immutable physical output binding per authenticated ordinary task. */
        public static Source ordinaryFile(org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued task,
                String scope) {
            var allocation = LanceOrdinarySlotClient.allocation(task, scope);
            return new Source(ByteString.copyFromUtf8("lance-ordinary/v1/")
                    .concat(sha256(ByteString.copyFrom(allocation))));
        }

        /** An uncertain producer can own external bytes even without a Native file manifest. */
        public static Source remoteShuffle(TaskRequest task) {
            var remote = org.pangrova.protocol.catalog.RemoteShuffleAdmission.window(task);
            return new Source(task.getSplitsCount() == 0 ? null : task.getSplits(0), remote);
        }

        private Source(ByteString ordinary) {
            this((DataSplit)null, ordinary);
        }

        private Source(DataSplit split, ByteString ordinary) {
            this.split = split;
            this.roster = java.util.List.of();
            this.event = null;
            this.compaction = false;
            this.dependencyApproval = ByteString.EMPTY;
            this.intervalReports = java.util.List.of();
            this.window = ordinary;
        }

        private boolean remoteShuffle() {
            return window.startsWith(ByteString.copyFromUtf8("remote-shuffle/v1/"));
        }

        private boolean externalWrite() {
            return window.startsWith(ByteString.copyFromUtf8("lance-ordinary/v1/"))
                    || originalMaterializationWriter() || remoteShuffle() || compaction || this == INSERT || partitionedIcebergInsert() || this == PAIMON_INSERT || originalPaimonMutation() || event != null
                    || (window.equals(ByteString.copyFromUtf8(MATERIALIZATION))
                    || window.equals(ByteString.copyFromUtf8("materialization-empty-output/v1")));
        }

        private Source(TaskRequest event) {
            this.split = null;
            this.roster = java.util.List.of();
            this.event = event;
            this.compaction = false;
            this.dependencyApproval = ByteString.EMPTY;
            this.intervalReports = java.util.List.of();
            this.window = ByteString.copyFromUtf8(event.getCdcIngest().hasRealtimeOutput()
                    ? "realtime-event/v1/" : "iceberg-cdc/v1/")
                    .concat(sha256(CanonicalTaskAdmissionSeals.create(event).toByteString()));
        }

        private Source(DataSplit split, String id) {
            this.split = split;
            this.roster = java.util.List.of();
            this.event = null;
            this.compaction = false;
            this.dependencyApproval = ByteString.EMPTY;
            this.intervalReports = java.util.List.of();
            this.window = ByteString.copyFromUtf8(id);
        }

        /** Keep the admitted source for the terminal Native report, including its original split ID. */
        public static Source nativeText(DataSplit split){return managed(split,"native-text-read-output/v1");}
        public static Source nativeAnn(DataSplit split) { return managed(split, "native-ann-read-output/v1"); }

        public static Source iceberg(DataSplit split) {
            return managed(split, "iceberg-read-output/v1");
        }

        /** A private output window preserves the exact source split through the terminal report. */
        public static Source materialization(DataSplit split) {
            return managed(split, MATERIALIZATION);
        }

        public static Source nativeMaterialization(TaskRequest task){
            org.pangrova.protocol.catalog.MaterializationTaskContract.nativePrefix(task);
            return task.getSplitsCount()==1?managed(task.getSplits(0),MATERIALIZATION)
                    :new Source(MATERIALIZATION,task.getSplitsList());
        }

        /** Original fully selected own source and output; the final actual signature binds the whole task. */
        public static Source nativeFullMaterialization(TaskRequest task,IcebergInputReader.Input input,
                MaterializationDefinitionClient.Intent intent,String output,String authorization) {
            org.pangrova.protocol.catalog.MaterializationTaskContract.nativePrefix(task);
            require(input.nativeEvidence().isPresent()&&input.membershipSha256().isPresent()
                    && input.snapshot().snapshotId()>0,"Missing original positive native proof");
            var id=fullIdentity(false,input,input.membershipSha256().orElseThrow(),intent.refreshOperationSha256(),output,authorization);
            return new Source(task.getSplitsList(),id,ByteString.EMPTY);
        }

        public static Source emptyFullMaterialization(TaskRequest task,IcebergInputReader.Input input,
                MaterializationDefinitionClient.Intent intent,String output,String authorization) {
            org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.prefix(task);
            require(task.getSplitsCount() == 0 && input.snapshot().snapshotId() == -1 && input.snapshot().headRevision() == 1,
                    "Missing original empty declaration");
            String proof=input.snapshot().emptyDeclarationProof().orElseThrow();
            return new Source(fullIdentity(true,input,proof,intent.refreshOperationSha256(),output,authorization));
        }

        static ByteString fullSource(boolean empty, java.util.UUID id, IcebergInputReader.Snapshot snapshot, String proof) {
            require(empty ? snapshot.snapshotId() == -1 && snapshot.headRevision() == 1
                    && snapshot.emptyDeclarationProof().filter(proof::equals).isPresent() : snapshot.snapshotId() > 0,
                    "Original full source purpose differs from its snapshot");
            return sha256(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeBytes("PANGROVA-META-MATERIALIZATION-FULL-SOURCE-WINDOW-V17\0");
                out.writeByte(empty ? 2 : 1);out.writeLong(id.getMostSignificantBits());out.writeLong(id.getLeastSignificantBits());
                // The Java Iceberg API uses -1 for no snapshot. The Meta commitment uses unsigned zero.
                out.writeLong(snapshot.headRevision());
                out.writeLong(empty ? 0 : snapshot.snapshotId());
                out.write(SourceCatalogIntentCodec.digestBytes(snapshot.headSha256()));
                out.write(SourceCatalogIntentCodec.digestBytes(proof));
            })));
        }

        private static ByteString fullIdentity(boolean empty,IcebergInputReader.Input input,String proof,
                String reservation,String output,String authorization) {
            int mode=empty?2:1;
            var source = fullSource(empty, input.uuid(), input.snapshot(), proof);
            var binding=sha256(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeBytes("PANGROVA-META-MATERIALIZATION-FULL-WRITER-BINDING-V17\0");
                out.writeByte(mode);out.write(SourceCatalogIntentCodec.digestBytes(reservation));
                out.write(SourceCatalogIntentCodec.digestBytes(output));out.write(SourceCatalogIntentCodec.digestBytes(authorization));
                source.writeTo(out);
            })));
            return (empty?EMPTY_FULL:NATIVE_FULL).concat(source).concat(binding);
        }

        /** The source identity is fixed before signing. The reserved original dependency window
         * also carries the actual enrolled Coordinator signature, rather than just a generic seal. */
        public static Source dependencyMaterialization(TaskRequest task, long snapshot, byte[] originalReaderDigest,
                String reservation, String output, String authorization, long pin, long cut) {
            org.pangrova.protocol.catalog.MaterializationTaskContract.dependencyPrefix(task, snapshot);
            boolean empty = task.getSplitsCount() == 0;
            require(originalReaderDigest.length == 32 && cut > 0 && pin > cut, "Invalid original dependency reader");
            var writerBinding = dependencyBinding(empty, reservation, output, authorization, pin, cut);
            var id = (empty ? EMPTY_DEPENDENCY : DEPENDENCY).concat(ByteString.copyFrom(originalReaderDigest))
                    .concat(writerBinding);
            return empty ? new Source(id) : new Source(task.getSplitsList(), id, ByteString.EMPTY);
        }

        static ByteString dependencyBinding(boolean empty, String reservation, String output, String authorization,
                long pin, long cut) {
            return sha256(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
                out.writeBytes(empty ? "PANGROVA-META-DEPENDENCY-EMPTY-WRITER-BINDING-V17\0"
                        : "PANGROVA-META-DEPENDENCY-WRITER-BINDING-V17\0");
                out.write(SourceCatalogIntentCodec.digestBytes(reservation));
                out.write(SourceCatalogIntentCodec.digestBytes(output));
                out.write(SourceCatalogIntentCodec.digestBytes(authorization));
                out.writeLong(pin); out.writeLong(cut);
            })));
        }

        public static Source intervalMaterialization(TaskRequest task,String preparation,String reservation,String output,
                String authorization,long held,long cut){
            org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.prefix(task);
            require(cut>0&&held>cut,"Missing original interval preparation");
            var binding=sha256(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeBytes("PANGROVA-META-INTERVAL-WRITER-BINDING-V17\0");
                out.write(SourceCatalogIntentCodec.digestBytes(reservation));
                out.write(SourceCatalogIntentCodec.digestBytes(output));out.write(SourceCatalogIntentCodec.digestBytes(authorization));
                out.writeLong(held);out.writeLong(cut);
            })));
            return new Source(task.getSplitsList(),INTERVAL.concat(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(preparation)))
                    .concat(binding),ByteString.EMPTY);
        }

        private Source(java.util.List<DataSplit> physical, ByteString identity, ByteString approval) {
            require(!physical.isEmpty(), "Missing dependency physical roster");
            this.split = physical.get(0);
            this.roster = physical.stream().map(DataSplit::getSplitId).toList();
            this.event = null;
            this.compaction = false;
            this.window = identity;
            this.dependencyApproval = approval;
            if(identity.startsWith(INTERVAL)){
                var grouped=new java.util.LinkedHashMap<String,java.util.List<DataSplit>>();
                for(var split:physical)grouped.computeIfAbsent(split.getSourceId(),ignored->new java.util.ArrayList<>()).add(split);
                require(grouped.size()==2,"Original interval role coverage changed");
                this.intervalReports=grouped.values().stream().map(role->{
                    var first=role.get(0);
                    require(role.stream().allMatch(member->member.getSourceSnapshot().equals(first.getSourceSnapshot())),"Changed original interval snapshot");
                    return SourceSnapshotReport.newBuilder().setSourceId(first.getSourceId()).setSnapshotId(first.getSourceSnapshot())
                            .setExpectedWorkUnits(role.size()).setCompletedWorkUnits(role.size()).build();
                }).toList();
            }else this.intervalReports=java.util.List.of();
        }

        private Source(Source original, ByteString approval) { this(original,approval,false); }

        private Source(Source original, ByteString approval, boolean sameWindow) {
            this.split = original.split;
            this.roster = original.roster;
            this.event = null;
            this.compaction = false;
            this.window = sameWindow ? original.window : original.window.concat(sha256(approval));
            this.dependencyApproval = approval;
            this.intervalReports=original.intervalReports;
        }

        public boolean dependencyMaterialization() {
            return window.startsWith(DEPENDENCY) || window.startsWith(EMPTY_DEPENDENCY);
        }

        public boolean intervalMaterialization(){return window.startsWith(INTERVAL);}
        private boolean nativeFull(){return window.startsWith(NATIVE_FULL);}
        private boolean emptyFull(){return window.startsWith(EMPTY_FULL);}
        public boolean originalMaterializationWriter(){return dependencyMaterialization()||intervalMaterialization()||nativeFull()||emptyFull();}
        private ByteString originalPrefix(){return intervalMaterialization()?INTERVAL:nativeFull()?NATIVE_FULL:emptyFull()?EMPTY_FULL:
                window.startsWith(EMPTY_DEPENDENCY)?EMPTY_DEPENDENCY:DEPENDENCY;}

        /** The signed exact original-purpose approval must precede external output custody. */
        public Source bindDependencyApproval(ByteString approval) {
            var marker=intervalMaterialization()?org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER:
                    nativeFull()?org.pangrova.protocol.catalog.MaterializationTaskContract.NATIVE_MARKER:
                    emptyFull()?org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER:
                    org.pangrova.protocol.catalog.MaterializationTaskContract.DEPENDENCY_MARKER;
            require(originalMaterializationWriter() && dependencyApproval.isEmpty()
                    && window.size() == originalPrefix().size() + 64
                    && approval.size() >= 4 && approval.size() <= 3072
                    && approval.startsWith(marker),
                    "Missing genuine dependency task approval");
            return new Source(this, approval);
        }

        /** Bounded immutable provider object: seal digest followed by the full signed original.
         * The same bytes are independently reconstructed from the verified signature in Meta. */
        public ByteString rosterBody(TaskAdmissionSealRequest seal) {
            if(partitionedIcebergInsert()) {
                var in=dependencyApproval.asReadOnlyByteBuffer();
                int length=seal.getSerializedSize();
                require(in.getInt()==0x50495057 && in.getInt()==length && in.remaining()>length
                        && dependencyApproval.substring(8,8+length).equals(seal.toByteString()),"Foreign partitioned write seal");
                return dependencyApproval;
            }
            if (!originalMaterializationWriter()) return seal.toByteString();
            require(!dependencyApproval.isEmpty() && window.size() == originalPrefix().size() + 96,
                    "Unbound dependency signature");
            var size = java.nio.ByteBuffer.allocate(2).putShort((short) dependencyApproval.size()).array();
            return (intervalMaterialization()?INTERVAL_MAGIC:nativeFull()?NATIVE_FULL_MAGIC:emptyFull()?EMPTY_FULL_MAGIC:DEPENDENCY_MAGIC).concat(sha256(seal.toByteString())).concat(ByteString.copyFrom(size))
                    .concat(dependencyApproval);
        }

        public static Source emptyMaterialization() {
            return new Source(null,"materialization-empty-output/v1");
        }

        /** The original reader pin has its own task window, never a private output write window. */
        public static Source materializationReader(DataSplit split) {
            return managed(split, "materialization-reader-output/v1");
        }

        public static Source paimonQuality(TaskRequest task,int purpose,String expressionSha256) {
            var splits = org.pangrova.protocol.catalog.PaimonQualityTaskContract.requireSplits(task,purpose,expressionSha256);
            String window = switch(purpose) {
                case 1 -> "quality-counts-output/v1";
                case 2 -> "quality-samples-output/v1";
                default -> throw new IllegalArgumentException("Unrecognized quality read purpose");
            };
            return splits.size()==1 ? new Source(splits.get(0),window) : new Source(window,splits);
        }

        public static Source lanceQuality(TaskRequest task,int purpose,String expressionSha256) {
            var splits=org.pangrova.protocol.catalog.LanceQualityTaskContract.requireRoster(task,purpose,expressionSha256);
            String window=switch(purpose){case 1->"quality-counts-output/v1";case 2->"quality-samples-output/v1";
                default->throw new IllegalArgumentException("Unrecognized Lance quality purpose");};
            return splits.size()==1?new Source(splits.get(0),window):new Source(window,splits);
        }

        public static Source paimonRead(TaskRequest task) {
            if (org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.candidate(task)) {
                return new Source(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.WINDOW,
                        org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.requireSplits(task));
            }
            var splits = org.pangrova.protocol.catalog.PaimonReadTaskContract.requireSplits(task);
            if (splits.size() == 1) return new Source(splits.get(0), "paimon-read-output/v1");
            return new Source("paimon-read-roster/v2",splits);
        }

        public static Source projected(TaskRequest task) {
            org.pangrova.protocol.catalog.IcebergProjectedTask.inspect(task);
            return new Source("iceberg-projected-roster/v1",task.getSplitsList());
        }

        private Source(String purpose,java.util.List<DataSplit> physical) {
            this.split = physical.get(0);
            this.roster = physical.stream().map(DataSplit::getSplitId).toList();
            this.event = null;
            this.compaction = false;
            this.dependencyApproval = ByteString.EMPTY;
            this.intervalReports = java.util.List.of();
            this.window = ByteString.copyFromUtf8(purpose);
        }

        private int workUnits() { return roster.isEmpty() ? 1 : roster.size(); }

        private boolean failedUnits(String task, org.pangrova.protocol.v2.TaskReport report) {
            var c = report.getCoverage();
            if (!roster.isEmpty()) return !c.getAllWorkUnitsFailed() && c.getFailedWorkUnitIdsList().equals(roster);
            return c.getAllWorkUnitsFailed() ? c.getFailedWorkUnitIdsCount() == 0
                    : c.getFailedWorkUnitIdsCount() == 1 && (split == null ? task : split.getSplitId())
                            .equals(c.getFailedWorkUnitIds(0));
        }

        /** A distinct pure read window for one exact external Lance registration. */
        public static Source ordinaryScalarLance(org.pangrova.protocol.v2.TaskRequest task) {
            return new Source("ordinary-lance-scalar-output/v1",org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.requireRoster(task));
        }

        public static Source protectedLance(org.pangrova.protocol.v2.TaskRequest task) {
            return new Source("protected-lance-read-output/v1",org.pangrova.protocol.catalog.ProtectedLanceTaskContract.requireRoster(task));
        }

        public static Source externalLance(org.pangrova.protocol.v2.TaskRequest task) {
            return new Source(org.pangrova.protocol.catalog.ExternalLanceReadQualification.requireShape(task),
                    "external-lance-read-output/v1");
        }

        /** A child has one exclusive task output, distinct from every foreground window. */
        public static Source quality(DataSplit split, int purpose) {
            return managed(split, switch (purpose) {
                case 1 -> "quality-counts-output/v1";
                case 2 -> "quality-samples-output/v1";
                default -> throw new IllegalArgumentException("Unrecognized quality read purpose");
            });
        }

        private static Source managed(DataSplit split, String window) {
            require(split.hasIcebergExactTableRoot(), "Missing Iceberg table root");
            ExactSourceReadContract.require(split);
            return new Source(split, window);
        }

        public ByteString id() {
            return window;
        }

        private boolean matches(TaskReport report) {
            var coverage = report.getCoverage();
            if (split == null) return coverage.getSourceSnapshotsCount() == 0;
            if (!report.hasCoverage()) return report.getState() != TaskState.TASK_STATE_FINISHED;
            if(intervalMaterialization()){
                var expected=intervalReports.stream().map(role->report.getState()==TaskState.TASK_STATE_FINISHED?role:
                        role.toBuilder().setCompletedWorkUnits(0).build()).collect(java.util.stream.Collectors.toUnmodifiableSet());
                return coverage.getSourceSnapshotsCount()==2&&expected.size()==2
                        &&expected.equals(java.util.Set.copyOf(coverage.getSourceSnapshotsList()));
            }
            var source = SourceSnapshotReport.newBuilder().setSourceId(split.getSourceId())
                    .setSnapshotId(split.getSourceSnapshot()).setExpectedWorkUnits(workUnits())
                    .setCompletedWorkUnits(report.getState() == TaskState.TASK_STATE_FINISHED ? workUnits() : 0).build();
            return coverage.getSourceSnapshotsCount() == 1 && source.equals(coverage.getSourceSnapshots(0));
        }
    }

    private final Source source;
    private final int ordinal;
    private final ByteString individualWorker;
    private final ByteString entry;
    private final TaskWindowMutationRequest identity;
    private final TaskWindowOwnerFence fence;
    private final TaskAdmissionSealRequest originalSeal;
    private final TaskWindowOpenAction open;
    private final ByteString attempt;
    private final ByteString checksum;
    private final String task;
    private final Function<TaskWindowMutationRequest, TaskWindowRecovery.Operation> prepare;

    ReadTaskWindow(Source source, ReadRoute route, CoordinatorProcessFence process,
            TaskAdmissionSealRequest input, ByteString originalRoster,
            ExactObjectRevision revision, String verifiedSha256, Instant expiry,
            Function<TaskWindowMutationRequest, TaskWindowRecovery.Operation> prepare) {
        this(source, route, process, input, originalRoster, revision, verifiedSha256, expiry, prepare, null, 0);
    }

    ReadTaskWindow(Source source, ReadRoute route, CoordinatorProcessFence process,
            TaskAdmissionSealRequest input, ByteString originalRoster,
            ExactObjectRevision revision, String verifiedSha256, Instant expiry,
            Function<TaskWindowMutationRequest, TaskWindowRecovery.Operation> prepare,
            org.pangrova.protocol.catalog.PaimonInsertRoster cohort, int ordinal) {
        this.ordinal = ordinal;
        if (cohort != null) {
            require(source == Source.PAIMON_INSERT && ordinal >= 0 && ordinal < cohort.count()
                    && cohort.member(ordinal).seal().equals(input) && originalRoster.equals(cohort.manifest())
                    && !expiry.isAfter(Instant.ofEpochMilli(cohort.deadlineEpochMillis())), "Foreign Paimon cohort slot");
        }
        require(input.getSerializedSize() <= 64 * 1024, "Oversized task seal");
        var seal = MetaWireCodec.snapshot(input, TaskAdmissionSealRequest.parser());
        originalSeal = seal;
        this.source = source;
        require(source.event == null || seal.equals(CanonicalTaskAdmissionSeals.create(source.event)),
                "Event window belongs to another original request");
        var original = seal.getAttempt();
        task = original.getTaskId();
        CanonicalTaskAdmissionSeals.validate(seal, task);
        var owner = original.getExecutionOwner();
        require(original.hasWorkerExecutionIdentity() && owner.getFencingToken() > 0
                && original.getControlEpoch() == route.getAuthorityEpoch()
                && original.getControlEpoch() > 0 && original.getPlanEpoch() > 0
                && owner.getOwnerId().equals(process.getIdentity().getCoordinatorId())
                && owner.getOwnerIncarnation().equals(process.getIdentity().getIncarnation())
                && !expiry.isAfter(Instant.ofEpochMilli(seal.getDeadlineEpochMs())),
                "Foreign task window");
        require(cohort != null || source.compaction || originalRoster.equals(source.rosterBody(seal)), "Foreign task roster");
        var roster = sha256(originalRoster);
        require(revision.sizeBytes() == originalRoster.size()
                && HexFormat.of().formatHex(roster.toByteArray()).equals(verifiedSha256),
                "Roster object differs from the original task");
        var execution = original.getQueryOrJobId();
        identity = TaskWindowMutationRequest.newBuilder().setRoute(route).setOwner(process)
                .setExecutionId(execution).setWindowId(cohort == null ? source.id() : org.pangrova.protocol.catalog.PaimonInsertRoster.WINDOW).setWindowAttemptNumber(1).build();
        fence = TaskWindowOwnerFence.newBuilder().setExecutionId(execution).setOwnerId(owner.getOwnerId())
                .setOwnerIncarnation(owner.getOwnerIncarnation()).setFencingToken(owner.getFencingToken()).build();
        attempt = sha256(original.toByteString());
        checksum = seal.getCanonicalRequestChecksum().getDigest();
        individualWorker = sha256(original.getWorkerExecutionIdentity().toByteString());
        entry = cohort == null ? attempt : cohort.member(ordinal).commitment(ordinal);
        int count = cohort == null ? 1 : cohort.count();
        open = TaskWindowOpenAction.newBuilder().setOwnerFence(fence).setScopeFence(TaskWindowChecks.scopeOf(identity))
                .setExpectedSlots(count).setSlotCount(count).setReservedCredits(count).setPlanRosterSha256(roster)
                .setParticipantSetSha256(cohort == null ? individualWorker : cohort.participants())
                .setExpiresAt(MetaWireCodec.encodeInstant(expiry))
                .setCanonicalRosterManifestRef(reference(new ObjectRef(revision, verifiedSha256))).build();
        this.prepare = prepare;
    }

    static ByteString reference(ObjectRef ref) {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            ImmutableRootRefCodec.writeObject(out, ref);
            return ByteString.copyFrom(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private TaskWindowMutationRequest.Builder request(ByteString operation, Instant deadline) {
        return identity.toBuilder().setOperationId(MetaWireCodec.snapshot(operation))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    /** Prepare the single-slot manifest bound to the original signed request. */
    public TaskWindowRecovery.Operation open(ByteString operation, Instant deadline) {
        return prepare.apply(request(operation, deadline).setOpen(open).build());
    }

    /** Return an unreserved group after a failed acquisition using the exact original Open receipt. */
    public TaskWindowRecovery.Operation closeEmpty(ByteString operation, Instant deadline, long openedRevision) {
        var close = TaskWindowCloseEmptyAction.newBuilder().setOwnerFence(fence).setOpenedRevision(openedRevision);
        return prepare.apply(request(operation, deadline).setCloseEmpty(close).build());
    }

    /** Reserve exactly one credit for the original attempt and its sink contract. */
    public TaskWindowRecovery.Operation reserve(ByteString operation, Instant deadline) {
        var reserve = TaskWindowReserveAction.newBuilder().setOwnerFence(fence).setSlotIndex(ordinal).setTaskId(task)
                .setSink(source.externalWrite() ? TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                        : TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT)
                .setRosterEntrySha256(entry).setCreditCost(1).setAttemptId(attempt.substring(0, 16));
        return prepare.apply(request(operation, deadline).setReserve(reserve).build());
    }

    /** Bind the first dispatch to the selected Worker incarnation and request checksum. */
    public TaskWindowRecovery.Operation dispatch(ByteString operation, Instant deadline, String workerId,
            String host, int httpPort) {
        var dispatch = TaskWindowDispatchAction.newBuilder().setOwnerFence(fence).setSlotIndex(ordinal)
                .setAttemptNumber(1).setAttemptId(attempt.substring(0, 16)).setTaskId(task)
                .setWorker(TaskWindowWorker.newBuilder().setWorkerId(workerId).setHost(host).setHttpPort(httpPort))
                .setWorkerIncarnationSha256(individualWorker)
                .setPlanRosterSha256(open.getPlanRosterSha256()).setRequestChecksum(checksum);
        return prepare.apply(request(operation, deadline).setDispatch(dispatch).build());
    }

    /** Commit one finished and drained output with the verified exact version of its full report. */
    public TaskWindowRecovery.Operation complete(ByteString operation, Instant deadline, TaskAdmissionSealRequest seal,
            TaskReport report, ExactObjectRevision outputManifest, String verifiedSha256) {
        return complete(operation,deadline,seal,report,outputManifest,verifiedSha256,null);
    }

    public boolean originalPaimonMutation() { return source.originalPaimonMutation(); }

    public void requireOriginalPaimonDelete(TaskAdmissionSealRequest seal, TaskReport report, byte[] fragment) {
        require(source.originalPaimonMutation() && originalSeal.equals(seal), "Foreign original DELETE result");
        PaimonDeleteWindow.encode(source.id(),seal,requireFinished(seal,report),fragment);
    }

    public TaskWindowRecovery.Operation complete(ByteString operation, Instant deadline, TaskAdmissionSealRequest seal,
            TaskReport report, ExactObjectRevision outputManifest, String verifiedSha256, byte[] originalPaimon) {
        var actual = requireFinished(seal, report);
        var exact = new ObjectRef(outputManifest, verifiedSha256);
        require(outputManifest.sizeBytes() == actual.getSerializedSize()
                && HexFormat.of().formatHex(sha256(actual.toByteString()).toByteArray()).equals(verifiedSha256),
                "Output manifest differs from the complete task report");
        var completion = TaskWindowCompleteAction.newBuilder().setOwnerFence(fence)
                .setSlotIndex(ordinal).setAttemptNumber(1).setAttemptId(attempt.substring(0, 16))
                .setRequestChecksum(checksum).setOutcome(TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED)
                .setDrainState(TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED)
                .setWinningAttemptNumber(1).setCanonicalOutputManifestRef(reference(exact))
                .addCoverage(TaskWindowInterval.newBuilder().setStart(ordinal).setEnd(ordinal));
        require(source.originalPaimonMutation()==(originalPaimon!=null),"Missing or foreign Paimon DELETE result");
        if (source.originalPaimonMutation()) completion.setOriginalPaimonMutationReport(
                PaimonDeleteWindow.encode(source.id(),seal,actual,originalPaimon));
        if (source.originalMaterializationWriter()) completion.setOriginalMaterializationReport(actual.toByteString());
        var draft = request(operation, deadline).setComplete(completion);
        var digest = TaskWindowCompletion.reportDigest(draft.build(), task);
        return prepare.apply(draft.setComplete(completion.setReportSha256(digest)).build());
    }

    /** Close a failed or cancelled dispatch only after the selected attempt has independently drained. */
    public TaskWindowRecovery.Operation cancel(ByteString operation, Instant deadline, TaskAdmissionSealRequest seal,
            TaskReport report) {
        var actual = requireCancelled(seal, report);
        var cancellation = TaskWindowCancelAction.newBuilder().setOwnerFence(fence)
                .setSlotIndex(ordinal).setAttemptNumber(1).setAttemptId(attempt.substring(0, 16))
                .setRequestChecksum(checksum).setCancelWindow(true).setProvenDrain(true)
                .setDrainProofSha256(sha256(actual.toByteString()));
        return prepare.apply(request(operation, deadline).setCancel(cancellation).build());
    }

    /** Validate before persisting a single-use output. No object can be reserved for a foreign report. */
    public void validateTerminal(TaskAdmissionSealRequest seal, TaskReport report) {
        if (report.getState() == TaskState.TASK_STATE_FINISHED) {
            requireFinished(seal, report);
        } else {
            requireCancelled(seal, report);
        }
    }

    private TaskReport requireFinished(TaskAdmissionSealRequest seal, TaskReport report) {
        var actual = requireDrained(seal, report);
        require(actual.getState() == TaskState.TASK_STATE_FINISHED, "Expected a finished task");
        if (source.originalMaterializationWriter() || source.originalPaimonMutation())
            require(actual.getSerializedSize() <= TaskWindowCompletion.MAX_DEPENDENCY_REPORT_BYTES,
                    "Original dependency completion exceeds bounded proof");
        if (source.event != null) return actual;
        require(actual.getReportOrigin() == TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                && actual.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED,
                "Expected a finished Native output");
        var coverage = actual.getCoverage();
        require(coverage.getCompletionState() == CompletionState.COMPLETION_STATE_COMPLETE
                && coverage.getExpectedWorkUnits() == source.workUnits() && coverage.getCompletedWorkUnits() == source.workUnits()
                && coverage.getCoverageRatio() == 1.0 && coverage.getFailedWorkUnitIdsCount() == 0
                && !coverage.getAllWorkUnitsFailed(), "Incomplete task coverage");
        return actual;
    }

    private TaskReport requireCancelled(TaskAdmissionSealRequest seal, TaskReport report) {
        var actual = requireDrained(seal, report);
        require(actual.getState() == TaskState.TASK_STATE_CANCELLED || actual.getState() == TaskState.TASK_STATE_FAILED,
                "Only a failed or cancelled dispatch can be withdrawn");
        if (actual.hasCoverage()) {
            var coverage = actual.getCoverage();
            require(coverage.getCompletionState() == CompletionState.COMPLETION_STATE_PARTIAL
                    && coverage.getExpectedWorkUnits() == source.workUnits() && coverage.getCompletedWorkUnits() == 0
                    && coverage.getCoverageRatio() == 0.0
                    && source.failedUnits(task, actual),
                    "Inconsistent read failure evidence");
        }
        return actual;
    }

    private boolean matchesOutput(TaskReport report) {
        if (source.remoteShuffle() || !source.externalWrite() || report.getState() != TaskState.TASK_STATE_FINISHED) {
            return !report.hasOutputManifestChecksum();
        }
        // PhysicalWriteTaskReportValidator independently binds the digest to the returned SDK bytes.
        var manifest = report.getOutputManifestChecksum();
        return report.hasNativeTaskStats() && !report.hasError()
                && manifest.getAlgorithm() == org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256
                && manifest.getDigest().size() == 32 && !manifest.getDigest().equals(ByteString.copyFrom(new byte[32]))
                && manifest.getUnknownFields().asMap().isEmpty();
    }

    private TaskReport requireDrained(TaskAdmissionSealRequest selected, TaskReport report) {
        require(originalSeal.equals(selected)
                && report.getSerializedSize() <= CanonicalExecutionDrainReports.MAX_CANONICAL_BYTES,
                "Foreign task seal or oversized drain report");
        var actual = MetaWireCodec.snapshot(report, TaskReport.parser());
        if (source.event != null) {
            requireEventReport(actual);
        } else {
            requireNativeReport(actual);
        }
        var receipt = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(actual);
        CanonicalExecutionDrainReports.decode(receipt.toByteArray(), originalSeal.getAttempt());
        return actual;
    }

    private void requireEventReport(TaskReport actual) {
        byte[] canonical;
        if (actual.getState() == TaskState.TASK_STATE_FINISHED) {
            canonical = WorkerTerminalTaskReports.workerExecuted(source.event, actual.getCdcEventTime());
        } else {
            canonical = WorkerTerminalTaskReports.workerExecutedFailure(source.event, actual.getState(),
                    actual.getError());
        }
        require(java.util.Arrays.equals(canonical, actual.toByteArray()), "Foreign Worker event report");
    }

    private void requireNativeReport(TaskReport actual) {
        require(actual.getAttempt().equals(originalSeal.getAttempt()) && !actual.hasCdcEventTime()
                && !actual.hasCompactionStageReceipt() && !actual.hasArtifactWork()
                && matchesOutput(actual) && actual.getWinningAttemptId().isEmpty()
                && actual.getCoverage().getUnknownFields().asMap().isEmpty()
                && source.matches(actual)
                && actual.getCoverage().getArtifactsCount() == 0
                && actual.getCoverage().getExactFallbacksCount() == 0,
                "Foreign attempt or foreign source coverage");
    }
}
