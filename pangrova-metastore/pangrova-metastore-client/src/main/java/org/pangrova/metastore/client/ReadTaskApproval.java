package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.IcebergReadTaskContract;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.HexFormat;

/** Detached approval for one sealed network task. Only the live Meta observation permits admission. */
@Internal
public final class ReadTaskApproval {
    private static final int RSA_PSS_SHA256 = 0x0804;
    private static final int ECDSA_P256_SHA256 = 0x0403;
    private static final int ED25519 = 0x0807;

    private ReadTaskApproval() {}

    /** Bind the exact original file roster to the selected SQL INSERT. */
    public static ByteString ordinaryFile(org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued task,
            String scope) {
        var allocation = LanceOrdinarySlotClient.allocation(task, scope);
        return SubmitTaskRequest.LANCE_ORDINARY_PREFIX.concat(ByteString.copyFrom(
                SourceCatalogIntentCodec.encode(out -> frame(out, allocation))));
    }

    /** Original signed external snapshot and inventory, distinct from every managed publication. */
    public static ByteString externalLance(ExternalRegistrationClient.Scope target,
            ExternalRegistrationClient.Registration registration, TaskRequest task) {
        var prefix = org.pangrova.protocol.catalog.ExternalLanceReadQualification.approvalPrefix(task);
        var split = task.getSplits(0);
        var catalog = split.getCatalog();
        var partition = split.getFileDetail().getScanPartition();
        var selected = partition.getExternalLance();
        var snapshot = registration.snapshot();
        if (!task.getSecurity().getPrincipal().equals(target.principal())
                || !task.getSecurity().getTenantId().equals(target.tenant())
                || !snapshot.tenant().equals(target.tenant())
                || !catalog.getCatalogName().equals(target.catalog())
                || !catalog.getCatalogIncarnationId().equals(target.incarnation())
                || catalog.getCatalogRevision() != target.revision()
                || !String.join(".", target.catalog(), target.schema(), target.table()).equals(split.getSourceId())
                || !registration.id().toString().equals(selected.getRegistrationId())
                || !snapshot.datasetUri().equals(selected.getDatasetUri())
                || snapshot.version() != selected.getVersion()
                || !snapshot.manifestSha256().equals(partition.getManifestSha256().getDigest())
                || !snapshot.schemaSha256().equals(partition.getPhysicalSchemaSha256().getDigest())
                || !selected.getEvidenceSha256().equals(ByteString.copyFrom(
                        Sha256Digests.sha256().digest(registration.evidence().toByteArray())))) {
            throw new IllegalArgumentException("External task changed its authorized registration");
        }
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            prefix.writeTo(out);
            out.writeLong(target.authorizationRevision());
            out.write(ExternalRegistrationClient.taskDigest(target, registration));
        }));
    }

    /** Pin an exact current discovery. Meta independently selects this same roster at Worker admission. */
    public static ByteString iceberg(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task) {
        return selected(target, input, task, IcebergReadTaskContract.prefix(task));
    }

    /** A complete direct-result split roster has one independent projected-read purpose. */
    public static ByteString projected(IcebergInputReader.Target target,IcebergInputReader.Input input,
            TaskRequest task,String sql,long epoch) {
        var physical=org.pangrova.protocol.catalog.IcebergProjectedTask.inspect(task);
        var first=task.getSplits(0);
        var originals=input.members().stream().filter(m->m.kind()==SourceBootstrapCodec.ReadMemberKind.DATA)
                .map(m->m.object().revision()).collect(java.util.stream.Collectors.toSet());
        var selected=task.getSplitsList().stream().map(ExactSourceReadContract::require)
                .collect(java.util.stream.Collectors.toSet());
        if(!originals.equals(selected)||selected.size()!=task.getSplitsCount()
                ||input.members().stream().anyMatch(m->m.kind()==SourceBootstrapCodec.ReadMemberKind.DELETE)
                ||!first.getSourceId().equals(String.join(".",target.catalog(),target.schema(),target.table()))
                ||!input.table().location().equals(first.getIcebergExactTableRoot())
                ||first.getFileDetail().getIceberg().getSnapshotId()!=input.snapshot().snapshotId()
                ||physical.index().isPresent()!=(epoch>0)||sql.length()>1024||!sql.chars().allMatch(c->c>0&&c<128))
            throw new IllegalArgumentException("Different projected read closure");
        var purpose=binding(target,input,task,first.getCatalog(),physical.prefix(),false);
        return purpose.concat(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            out.writeByte(physical.spatial()?2:1);out.writeLong(physical.value());text(out,sql);
            if(physical.index().isEmpty())out.writeByte(0);
            else {var i=physical.index().orElseThrow();out.writeByte(1);out.writeLong(i.id().getMostSignificantBits());
                out.writeLong(i.id().getLeastSignificantBits());out.writeInt(i.generation());out.writeLong(epoch);i.files().writeTo(out);}
        })));
    }

    /** Bind the independently checked equality and retained remote index to the original physical read. */
    public static ByteString indexedIceberg(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, long epoch) {
        if (epoch<=0) throw new IllegalArgumentException("Missing original scalar publication revision");
        var selected=org.pangrova.protocol.catalog.IcebergScalarTaskContract.inspect(task);
        return selected(target,input,task,org.pangrova.protocol.catalog.IcebergScalarTaskContract.prefix(task)).concat(
            ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeLong(selected.id().getMostSignificantBits()); out.writeLong(selected.id().getLeastSignificantBits());
                out.writeInt(selected.generation()); out.writeLong(epoch); selected.artifact().writeTo(out);
                text(out,selected.field()); out.writeLong(selected.value());
            })));
    }

    /** Bind the child's sealed plan to the accepted original parent's exact rule and purpose. */
    public static ByteString quality(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, IcebergInputReader.Child child, int purpose, String expressionSha256) {
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        var parent = child.parent().anchor();
        if (!child.executionId().equals(attempt.getQueryOrJobId()) || child.token() != owner.getFencingToken()
                || !parent.ownerId().equals(owner.getOwnerId())
                || !parent.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || (purpose != 1 && purpose != 2) || !Sha256Digests.isSha256Hex(expressionSha256)) {
            throw new IllegalArgumentException("Foreign quality task or rule");
        }
        var prefix = IcebergReadTaskContract.qualityPrefix(task, purpose, expressionSha256);
        var managed = selected(target, input, task, prefix);
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            managed.writeTo(out);
            text(out, parent.executionId());
            out.writeLong(parent.fencingToken());
            out.writeLong(child.ruleId());
            out.writeLong(child.ruleRevision());
            out.writeByte(child.writeCommitFingerprint().isPresent() ? purpose + 2 : purpose);
            out.write(HexFormat.of().parseHex(expressionSha256));
            if (child.writeCommitFingerprint().isPresent()) {
                out.write(HexFormat.of().parseHex(child.writeCommitFingerprint().orElseThrow()));
            }
        }));
    }

    /** A confirmed logical generation pin selects the exact immutable Native output, not a write or COUNT grant. */
    public static ByteString materializationReader(MaterializationReaderClient.Observation observed,
            IcebergInputReader.Target target, IcebergInputReader.Input input, TaskRequest task) {
        if (!(observed.selection() instanceof MaterializationReaderClient.Pinned generation)
                || !target.tenant().equals(observed.request().scope().tenant())
                || !target.principal().equals(observed.request().scope().principal())
                || target.authorizationRevision() != observed.request().scope().authorizationRevision()
                || !target.catalog().equals(observed.request().logical().catalog())
                || !target.incarnation().equals(generation.catalogIncarnation())
                || target.catalogRevision() != generation.catalogRevision()
                || !"__pangrova_materializations".equals(target.schema())
                || !target.table().equals(generation.physicalTable())
                || !input.uuid().equals(generation.tableUuid())
                || input.snapshot().snapshotId() != generation.nativeSnapshot()
                || input.snapshot().headRevision() != generation.nativeHeadRevision()
                || !input.snapshot().headSha256().equals(generation.nativeHeadSha256())
                || !input.metadata().equals(generation.metadata().revision())
                || !input.metadataSha256().equals(generation.metadata().contentSha256())
                || input.signedRosterSha256().isPresent() || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) {
            throw new IllegalArgumentException("Different original materialization reader evidence");
        }
        var fields = input.columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        return org.pangrova.protocol.catalog.MaterializationReaderTaskContract.approval(
                task, observed.request().body(), observed.pinRevision(), generation.nativeHeadSha256(),
                generation.metadata().contentSha256(),
                org.pangrova.protocol.catalog.MaterializationReaderTaskContract.rosterDigest(fields),
                input.membershipSha256().orElseThrow());
    }

    /** Every partition, including a consumer, remains subject to the original Iceberg read authority. */
    public static ByteString remoteShuffle(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, org.pangrova.protocol.v2.DataSplit admitted, ByteString caller, int workerPort) {
        var prefix = org.pangrova.protocol.catalog.RemoteShuffleAdmission.selection(task, admitted,
                caller, workerPort);
        return selected(target, input, task, prefix, admitted);
    }

    /** The complete original SDK roster is bound before stage placement, never supplied by a Worker. */
    public static ByteString nativeRemoteShuffle(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, java.util.List<org.pangrova.protocol.v2.DataSplit> original, ByteString caller, int port) {
        if (original.isEmpty() || original.size() > 512 || !java.util.Set.copyOf(original).containsAll(task.getSplitsList())) {
            throw new SecurityException("Shuffle assignment left the admitted native source");
        }
        var first = original.get(0);
        var prefix = org.pangrova.protocol.catalog.RemoteShuffleAdmission.nativeSelection(task, first, caller, port);
        return nativeSource(target, input, task, prefix, first);
    }

    /** Original positive source cut used only for downstream exchange consumers. */
    public record ShuffleInput(IcebergInputReader.Target target, IcebergInputReader.Input input,
            org.pangrova.protocol.v2.DataSplit original) {}

    /** Every original is signed independently in unsigned table UUID order under one query identity. */
    public static ByteString nativeShuffleConsumer(TaskRequest task, java.util.List<ShuffleInput> inputs,
            ByteString caller, int port) {
        var sources = java.util.List.copyOf(inputs);
        if (sources.size() < 2 || sources.size() > 16 || task.getSplitsCount() != 0
                || task.getExchangeInputsCount() == 0) {
            throw new SecurityException("Missing original exchange input set");
        }
        var prefix = org.pangrova.protocol.catalog.RemoteShuffleAdmission.nativeConsumerSelection(
                task, sources.size(), caller, port);
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            prefix.writeTo(out);
            String previous = "";
            var names = new java.util.HashSet<String>();
            var roots = new java.util.HashSet<String>();
            var memberships = new java.util.HashSet<String>();
            long revision = sources.get(0).target().authorizationRevision();
            for (var source : sources) {
                var input = source.input();
                String uuid = input.uuid().toString();
                if (previous.compareTo(uuid) >= 0 || source.target().authorizationRevision() != revision
                        || !names.add(source.original().getSourceId()) || !roots.add(input.table().location())
                        || !memberships.add(input.membershipSha256().orElseThrow())
                        || input.snapshot().snapshotId() <= 0) {
                    throw new SecurityException("Changed exchange source set");
                }
                previous = uuid;
                out.writeLong(input.snapshot().snapshotId());
                nativeSource(source.target(), input, task, ByteString.EMPTY, source.original()).writeTo(out);
            }
        }));
    }

    private static ByteString selected(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, ByteString prefix) {
        return selected(target, input, task, prefix, task.getSplits(0));
    }

    private static ByteString selected(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, ByteString prefix, org.pangrova.protocol.v2.DataSplit split) {
        var deployment = split.getCatalog();
        var table = input.table();
        var snapshot = input.snapshot();
        var files = input.members().stream().filter(m -> m.kind() == SourceBootstrapCodec.ReadMemberKind.DATA
                || m.kind() == SourceBootstrapCodec.ReadMemberKind.DELETE).toList();
        if (files.size() != 1
                || files.get(0).kind() != SourceBootstrapCodec.ReadMemberKind.DATA
                || !files.get(0).object().revision().equals(ExactSourceReadContract.require(split))
                || !table.location().equals(split.getIcebergExactTableRoot())
                || !split.getSourceId().equals(String.join(".", target.catalog(), target.schema(), target.table()))
                || snapshot.snapshotId() != split.getFileDetail().getIceberg().getSnapshotId()) {
            throw new IllegalArgumentException("Missing the exact admitted Iceberg source");
        }
        return binding(target, input, task, deployment, prefix, false);
    }

    /** The selected stream can append only to the exact writable snapshot at this authority revision. */
    public static ByteString icebergCdc(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task) {
        var cdc = task.getCdcIngest();
        if (!input.uuid().toString().equals(cdc.getTargetTableUuid())
                || cdc.getBaseSnapshotId() != input.snapshot().snapshotId()
                || !input.supportsCdcAppend(Instant.now())) {
            throw new IllegalArgumentException("Mismatched Iceberg CDC input");
        }
        return binding(target, input, task, cdc.getWrite().getConnector().getCatalog(),
                org.pangrova.protocol.catalog.IcebergCdcAdmission.prefix(task), true);
    }

    /** Sign an INSERT only for the original unfiltered target and the exact physical write binding. */
    public static ByteString insert(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, String writeOutputSha256, String authorizationSha256) {
        var prefix = IcebergWriteTaskContract.prefix(task);
        var output = task.getExecutionOptions().getWrite().getOutputBinding();
        if (!Sha256Digests.sha256Hex(output.toByteArray()).equals(writeOutputSha256)
                || !Sha256Digests.isSha256Hex(authorizationSha256) || "0".repeat(64).equals(authorizationSha256)
                || input.snapshot().snapshotId() <= 0 && input.snapshot().writePolicy().isEmpty()
                || !String.join(".", target.catalog(), target.schema(), target.table())
                        .equals(task.getExecutionOptions().getWrite().getTargetTable())) {
            throw new IllegalArgumentException("Changed managed INSERT target or authorization");
        }
        var framed = prefix.concat(ByteString.copyFrom(SourceCatalogIntentCodec.encode(
                out -> out.writeLong(input.snapshot().snapshotId()))));
        return binding(target, input, task, output.getConnector().getCatalog(), framed, true)
                .concat(ByteString.copyFrom(HexFormat.of().parseHex(writeOutputSha256)))
                .concat(ByteString.copyFrom(HexFormat.of().parseHex(authorizationSha256)));
    }

    /** The Worker reads one exact admitted source and writes only its own reserved candidate. */
    public static ByteString materialization(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, MaterializationDefinitionClient.Intent intent, String outputSha256,
            String authorizationSha256) {
        boolean nativeInput=input.nativeEvidence().isPresent();
        if (intent.firstSnapshot().isPresent()) {
            var first = intent.firstSnapshot().orElseThrow();
            if (!nativeInput || input.snapshot().headRevision() != 2
                    || input.snapshot().snapshotId() != first.targetSnapshot()
                    || !input.snapshot().headSha256().equals(first.targetHeadSha256())
                    || org.pangrova.protocol.catalog.MaterializationFullPlan.inspect(task).result().grouped().isEmpty()) {
                throw new SecurityException("Changed original first snapshot aggregate");
            }
        }
        var prefix=nativeInput ? org.pangrova.protocol.catalog.MaterializationTaskContract.nativePrefix(task)
                : org.pangrova.protocol.catalog.MaterializationTaskContract.prefix(task);
        if (!(intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh)
                || !intent.owner().anchor().executionId().equals(task.getAttempt().getQueryOrJobId())
                || intent.scope().authorizationRevision() != target.authorizationRevision()
                || !intent.scope().tenant().equals(target.tenant())
                || !intent.scope().principal().equals(target.principal())
                || !refresh.sourceHeads().equals(java.util.List.of(input.snapshot().headRevision()))
                || !Sha256Digests.sha256Hex(task.getExecutionOptions().getWrite().getOutputBinding().toByteArray())
                        .equals(outputSha256)) {
            throw new IllegalArgumentException("Materialization execution or source changed");
        }
        var source = new MaterializationAuthorityClient.Name(target.catalog(), target.schema(), target.table());
        var deployment = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        if (!deployment.getCatalogName().equals(intent.name().catalog())
                || !deployment.getCatalogIncarnationId().equals(intent.catalogIncarnation())
                || deployment.getCatalogRevision() != intent.catalogRevision()
                || !intent.sources().equals(java.util.List.of(new MaterializationAuthorityClient.Source(
                        source, target.incarnation(), input.uuid())))) {
            throw new IllegalArgumentException("Changed materialization source or deployment");
        }
        var original=nativeInput ? nativeMaterializationSource(target,input,task,prefix) : selected(target,input,task,prefix);
        return original.concat(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            out.writeLong(refresh.prepared().tableUuid().getMostSignificantBits());
            out.writeLong(refresh.prepared().tableUuid().getLeastSignificantBits());
            out.write(SourceCatalogIntentCodec.digestBytes(intent.refreshOperationSha256()));
            out.write(SourceCatalogIntentCodec.digestBytes(outputSha256));
            out.write(SourceCatalogIntentCodec.digestBytes(authorizationSha256));
        })));
    }

    /** One original APPEND interval and two distinct actual bound Native roles. */
    public static ByteString intervalMaterialization(TaskRequest task,MaterializationDefinitionClient.Intent intent,
            MaterializationIntervalClient.Observation original,String outputSha256,String authorizationSha256){
        var request=original.request();var interval=intent.interval().orElseThrow();
        var roles=org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.roles(task);
        var base=original.role(3);var target=original.role(1);
        var deploy=roles.base().get(0).getCatalog();var write=task.getExecutionOptions().getWrite();
        if(interval.grouped()!=null){
            if(interval.mode()!=request.mode()||roles.partitionFilter().isPresent())throw new SecurityException("Foreign interval writer");
            org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.requireKeyedPlan(roles,interval.mode(),interval.grouped());
        }else if((interval.mode()==org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY)!=roles.partitionFilter().isEmpty()
                ||roles.keyedFilter().isPresent()){
            throw new SecurityException("Foreign interval writer");
        }
        if(!(intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh)||!request.matches(intent)
                ||interval.mode()!=request.mode()
                ||!request.owner().anchor().executionId().equals(task.getAttempt().getQueryOrJobId())
                ||!request.scope().tenant().equals(task.getSecurity().getTenantId())||!request.scope().principal().equals(task.getSecurity().getPrincipal())
                ||!request.name().catalog().equals(deploy.getCatalogName())||!request.catalogIncarnation().equals(deploy.getCatalogIncarnationId())
                ||request.catalogRevision()!=deploy.getCatalogRevision()
                ||!matchesIntervalRole(roles.base().get(0),base)||!matchesIntervalRole(roles.target().get(0),target)
                ||!outputSha256.equals(Sha256Digests.sha256Hex(write.getOutputBinding().toByteArray())))throw new SecurityException("Foreign interval writer");
        return org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.prefix(task).concat(ByteString.copyFrom(
                SourceCatalogIntentCodec.encode(out->{
                    out.writeLong(request.scope().authorizationRevision());out.writeLong(request.catalogRevision());
                    out.write(SourceCatalogIntentCodec.digestBytes(request.digest()));
                    out.writeLong(original.revision());out.writeLong(request.scope().minimumPublicationRevision());
                    out.write(SourceCatalogIntentCodec.digestBytes(original.rosterSha256()));
                    out.write(SourceCatalogIntentCodec.digestBytes(interval.exactSdkIntervalSha256()));
                    out.writeByte(MaterializationDefinitionClient.intervalModeTag(interval.mode()));
                    if(interval.grouped()!=null)interval.grouped().write(out);
                    out.writeLong(request.baseGeneration().getMostSignificantBits());out.writeLong(request.baseGeneration().getLeastSignificantBits());
                    out.writeLong(request.beforeSnapshot());intervalEndpoint(out,base);intervalEndpoint(out,target);
                    text(out,request.name().catalog());text(out,request.catalogIncarnation());
                    out.writeLong(refresh.prepared().tableUuid().getMostSignificantBits());out.writeLong(refresh.prepared().tableUuid().getLeastSignificantBits());
                    out.write(SourceCatalogIntentCodec.digestBytes(intent.refreshOperationSha256()));
                    out.write(SourceCatalogIntentCodec.digestBytes(outputSha256));out.write(SourceCatalogIntentCodec.digestBytes(authorizationSha256));
                })));
    }
    private static boolean matchesIntervalRole(org.pangrova.protocol.v2.DataSplit split,MaterializationIntervalClient.Endpoint endpoint){
        var table=endpoint.table();return split.getSourceId().equals(String.join(".",table.catalog(),table.schema(),table.table()))
                &&split.getIcebergExactTableRoot().equals(endpoint.root())&&split.getFileDetail().getIceberg().getSnapshotId()==endpoint.snapshot();
    }
    private static void intervalEndpoint(DataOutputStream out,MaterializationIntervalClient.Endpoint endpoint)throws IOException{
        out.writeLong(endpoint.tableUuid().getMostSignificantBits());out.writeLong(endpoint.tableUuid().getLeastSignificantBits());
        out.writeLong(endpoint.headRevision());out.writeLong(endpoint.snapshot());out.write(SourceCatalogIntentCodec.digestBytes(endpoint.headSha256()));
        endpoint.wire().getNativeMembershipSha256().writeTo(out);
        text(out,endpoint.table().schema());text(out,endpoint.table().table());
    }

    /** A private logical dependency may only feed its own original confirmed private write. */
    public static ByteString dependencyMaterialization(IcebergInputReader.Target target,IcebergInputReader.Input input,
            TaskRequest task,MaterializationDefinitionClient.Intent intent,String outputSha256,String authorizationSha256,
            MaterializationReaderClient.Request reader,MaterializationReaderClient.Observation observed,Map<Integer,String> fields){
        var prefix=org.pangrova.protocol.catalog.MaterializationTaskContract.dependencyPrefix(task, input.snapshot().snapshotId());
        var read=reader.dependency().orElseThrow();
        if(!(intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh)||intent.dependency().isEmpty()
                ||!intent.dependency().orElseThrow().equals(MaterializationDefinitionClient.DependencySeedBinding.original(reader))
                ||intent.interval().isPresent()||!reader.owner().equals(intent.owner())||!reader.acceptanceSha256().equals(intent.acceptanceSha256())
                ||!reader.scope().equals(intent.scope())||!observed.request().equals(reader)||!(observed.selection() instanceof MaterializationReaderClient.Pinned generation)
                ||!intent.name().equals(read.downstream())||!intent.incarnation().equals(read.incarnation())||intent.epoch()!=read.epoch()
                ||!refresh.definitionSha256().equals(read.definitionSha256())||!refresh.sourceHeads().equals(List.of(generation.generationRevision()))
                ||!intent.sources().equals(List.of(MaterializationAuthorityClient.Source.logical(reader.logical(),generation.catalogIncarnation(),generation.incarnation())))
                ||!generation.tableUuid().equals(input.uuid())||generation.nativeHeadRevision()!=input.snapshot().headRevision()
                ||generation.nativeSnapshot()!=input.snapshot().snapshotId()||!generation.nativeHeadSha256().equals(input.snapshot().headSha256())
                ||!generation.metadata().revision().equals(input.metadata())||!generation.metadata().contentSha256().equals(input.metadataSha256())
                ||!Sha256Digests.sha256Hex(task.getExecutionOptions().getWrite().getOutputBinding().toByteArray()).equals(outputSha256))throw new SecurityException("Changed original dependency writer");
        var deployment=task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        if(!deployment.getCatalogName().equals(intent.name().catalog())||!deployment.getCatalogIncarnationId().equals(intent.catalogIncarnation())
                ||deployment.getCatalogRevision()!=intent.catalogRevision())throw new SecurityException("Changed original dependency output deployment");
        var original=nativeMaterializationSource(target,input,task,prefix);
        return original.concat(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            out.writeLong(refresh.prepared().tableUuid().getMostSignificantBits());out.writeLong(refresh.prepared().tableUuid().getLeastSignificantBits());
            out.write(SourceCatalogIntentCodec.digestBytes(intent.refreshOperationSha256()));out.write(SourceCatalogIntentCodec.digestBytes(outputSha256));
            out.write(SourceCatalogIntentCodec.digestBytes(authorizationSha256));
            out.write(reader.digest());out.writeLong(observed.pinRevision());out.writeLong(reader.scope().minimumPublicationRevision());
            out.write(SourceCatalogIntentCodec.digestBytes(org.pangrova.protocol.catalog.MaterializationReaderTaskContract.rosterDigest(fields)));
        })));
    }

    private static ByteString nativeMaterializationSource(IcebergInputReader.Target target,IcebergInputReader.Input input,
            TaskRequest task,ByteString prefix) {
        if (task.getSplitsCount() == 0 && prefix.startsWith(org.pangrova.protocol.catalog.MaterializationTaskContract.DEPENDENCY_MARKER)) {
            return nativeSource(target, input, task, prefix, task.getExecutionOptions().getWrite().getOutputBinding()
                    .getConnector().getCatalog(), org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.source(task));
        }
        return nativeSource(target, input, task, prefix, task.getSplits(0));
    }

    private static ByteString nativeSource(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, ByteString prefix, org.pangrova.protocol.v2.DataSplit split) {
        if (input.snapshot().snapshotId() != split.getFileDetail().getIceberg().getSnapshotId()
                || !input.table().location().equals(split.getIcebergExactTableRoot())) {
            throw new SecurityException("Changed original native Iceberg snapshot");
        }
        return nativeSource(target, input, task, prefix, split.getCatalog(), split.getSourceId());
    }

    private static ByteString nativeSource(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, ByteString prefix, org.pangrova.protocol.v2.CatalogExecutionBinding deployment, String source) {
        if(input.nativeEvidence().isEmpty() || input.membershipSha256().isEmpty()
                || input.signedRosterSha256().isPresent() || !input.members().isEmpty()
                || input.rowFilter().isPresent() || input.columns().stream().anyMatch(c->!c.readable()||c.requiresMask())
                || !input.uuid().toString().equals(input.table().tableUuid())
                || !task.getSecurity().getTenantId().equals(target.tenant())||!task.getSecurity().getPrincipal().equals(target.principal())
                || !deployment.getCatalogName().equals(target.catalog())||!deployment.getCatalogIncarnationId().equals(target.incarnation())
                ||deployment.getCatalogRevision()!=target.catalogRevision()
                ||!source.equals(String.join(".",target.catalog(),target.schema(),target.table()))) {
            throw new SecurityException("Changed original native Iceberg source");
        }
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            prefix.writeTo(out);
            out.writeLong(target.authorizationRevision());out.writeLong(target.catalogRevision());
            out.writeLong(input.uuid().getMostSignificantBits());out.writeLong(input.uuid().getLeastSignificantBits());
            out.writeLong(input.snapshot().headRevision());
            out.write(SourceCatalogIntentCodec.digestBytes(input.snapshot().headSha256()));
            out.write(SourceCatalogIntentCodec.digestBytes(input.membershipSha256().orElseThrow()));
            text(out,target.catalog());text(out,target.incarnation());text(out,target.schema());text(out,target.table());
        }));
    }

    /** Original empty declaration + same exact reserved private output. No positive snapshot or split is serialized. */
    public static ByteString emptyMaterialization(IcebergInputReader.Target target,IcebergInputReader.Input input,
            TaskRequest task,MaterializationDefinitionClient.Intent intent,String outputSha256,String authorizationSha256) {
        var source=String.join(".",target.catalog(),target.schema(),target.table());
        var output=task.getExecutionOptions().getWrite().getOutputBinding();
        var deployment=output.getConnector().getCatalog();
        var prefix=org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.prefix(task);
        if (!(intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh)
                || input.snapshot().emptyDeclarationProof().isEmpty() || input.snapshot().headRevision()!=1
                || input.snapshot().writePolicy().isPresent() || input.membershipSha256().isPresent() || !input.members().isEmpty()
                || input.rowFilter().isPresent() || input.columns().stream().anyMatch(c->!c.readable()||c.requiresMask())
                || !intent.owner().anchor().executionId().equals(task.getAttempt().getQueryOrJobId())
                || intent.scope().authorizationRevision()!=target.authorizationRevision()
                || !intent.scope().tenant().equals(target.tenant()) || !intent.scope().principal().equals(target.principal())
                || !task.getSecurity().getTenantId().equals(target.tenant()) || !task.getSecurity().getPrincipal().equals(target.principal())
                || !intent.sources().equals(java.util.List.of(new MaterializationAuthorityClient.Source(
                        new MaterializationAuthorityClient.Name(target.catalog(),target.schema(),target.table()),
                        target.incarnation(),input.uuid()))) || !refresh.sourceHeads().equals(java.util.List.of(1L))
                || !source.equals(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.source(task))
                || !deployment.getCatalogName().equals(intent.name().catalog())
                || !deployment.getCatalogIncarnationId().equals(intent.catalogIncarnation())
                || deployment.getCatalogRevision()!=intent.catalogRevision()
                || !Sha256Digests.sha256Hex(output.toByteArray()).equals(outputSha256)) {
            throw new SecurityException("Changed original empty materialization source or output");
        }
        return prefix.concat(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            out.writeLong(target.authorizationRevision());
            out.writeLong(target.catalogRevision());
            out.writeLong(input.uuid().getMostSignificantBits());
            out.writeLong(input.uuid().getLeastSignificantBits());
            out.write(SourceCatalogIntentCodec.digestBytes(input.snapshot().headSha256()));
            out.write(SourceCatalogIntentCodec.digestBytes(input.snapshot().emptyDeclarationProof().orElseThrow()));
            out.write(SourceCatalogIntentCodec.digestBytes(input.metadataSha256()));
            text(out,target.catalog());text(out,target.incarnation());text(out,target.schema());text(out,target.table());
            out.writeLong(refresh.prepared().tableUuid().getMostSignificantBits());
            out.writeLong(refresh.prepared().tableUuid().getLeastSignificantBits());
            out.write(SourceCatalogIntentCodec.digestBytes(intent.refreshOperationSha256()));
            out.write(SourceCatalogIntentCodec.digestBytes(outputSha256));
            out.write(SourceCatalogIntentCodec.digestBytes(authorizationSha256));
        })));
    }

    /** A raw row selection is bound to a committed slot, never just the table name. */
    public static ByteString paimonRead(PaimonCatalogClient.Schema row, TaskRequest task, int ordinal) {
        return paimonRead(row, task, java.util.List.of(ordinal));
    }

    public static ByteString paimonRead(PaimonCatalogClient.Schema row, TaskRequest task, java.util.List<Integer> ordinals) {
        return paimonReadBody(row, task, ordinals, org.pangrova.protocol.catalog.PaimonReadTaskContract.prefix(task));
    }

    public static ByteString paimonLogicalRead(PaimonCatalogClient.Schema row,TaskRequest task,java.util.List<java.util.List<Integer>> groups) {
        var type=org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.prefix(task);
        var splits=task.getSplitsList();
        var head=row.published().orElseThrow();
        var all=groups.stream().flatMap(java.util.List::stream).toList();
        if(groups.size()!=splits.size() || new java.util.HashSet<>(all).size()!=all.size()
                || all.stream().anyMatch(i->i<0 || i>=head.members())) throw new SecurityException("Wrong logical membership roster");
        for(int i=0;i<groups.size();i++){
            if(groups.get(i).size()!=org.pangrova.protocol.source.ExactSourceReadContract.memberRevisions(splits.get(i)).size())
                throw new SecurityException("Changed native Paimon bucket members");
        }
        requirePaimonRow(row,task);
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
            type.writeTo(out);writePaimonRow(out,row);
            out.writeShort(groups.size());
            for(int i=0;i<groups.size();i++){
                var members=org.pangrova.protocol.source.ExactSourceReadContract.memberRevisions(splits.get(i));
                out.writeShort(members.size());
                for(int j=0;j<members.size();j++){
                    out.writeInt(groups.get(i).get(j));
                    org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.memberDigest(members.get(j)).writeTo(out);
                }
            }
        }));
    }

    public static ByteString paimonQualityRead(PaimonCatalogClient.Schema row, TaskRequest task,
            java.util.List<Integer> ordinals, PaimonQualityReaderClient.Pin pin) {
        var original=pin.request().original();
        if(!row.uuid().equals(original.uuid()) || row.parentSnapshot()!=original.snapshot()
                || !row.actor().equals(original.actor()) || !row.tenant().equals(original.tenant())
                || !task.getAttempt().getQueryOrJobId().equals(pin.request().childExecution())) {
            throw new SecurityException("Wrong original Paimon quality task");
        }
        var prefix=org.pangrova.protocol.catalog.PaimonQualityTaskContract.prefix(task,pin.request().stageTag(),
                pin.request().expressionSha256(),ByteString.copyFrom(pin.request().body()),pin.revision(),pin.sha256());
        return paimonReadBody(row,task,ordinals,prefix);
    }

    private static void requirePaimonRow(PaimonCatalogClient.Schema row,TaskRequest task) {
        var head = row.published().orElseThrow();
        var split = task.getSplits(0);
        var deployment = split.getCatalog();
        if (!task.getSecurity().getPrincipal().equals(row.actor())
                || !task.getSecurity().getTenantId().equals(row.tenant())
                || !deployment.getCatalogName().equals(row.catalog())
                || !deployment.getCatalogIncarnationId().equals(row.incarnation())
                || deployment.getCatalogRevision() != row.catalogRevision()
                || !String.join(".", row.catalog(), row.schema(), row.table()).equals(split.getSourceId())
                || head.snapshot() != split.getFileDetail().getPaimon().getSnapshotId()) {
            throw new IllegalArgumentException("Changed Paimon deployment, subject or original");
        }
    }

    private static void writePaimonRow(java.io.DataOutputStream out,PaimonCatalogClient.Schema row) throws java.io.IOException {
        var head=row.published().orElseThrow();
        out.writeLong(row.authorizationRevision());
        text(out, row.catalog());
        text(out, row.incarnation());
        out.writeLong(row.catalogRevision());
        text(out, row.schema());
        text(out, row.table());
        out.writeLong(row.uuid().getMostSignificantBits());
        out.writeLong(row.uuid().getLeastSignificantBits());
        out.writeLong(head.applied());
        out.writeLong(head.snapshot());
        out.write(HexFormat.of().parseHex(head.requestDigest()));
    }

    private static ByteString paimonReadBody(PaimonCatalogClient.Schema row, TaskRequest task,
            java.util.List<Integer> ordinals, ByteString prefix) {
        requirePaimonRow(row,task);
        var head=row.published().orElseThrow();
        if (ordinals.size() != task.getSplitsCount() || ordinals.stream().anyMatch(i -> i < 0 || i >= head.members())
                || new java.util.HashSet<>(ordinals).size() != ordinals.size()) {
            throw new IllegalArgumentException("Changed Paimon read deployment, subject or original");
        }
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            prefix.writeTo(out);
            writePaimonRow(out,row);
            if (ordinals.size() == 1) {
                out.writeInt(ordinals.get(0));
            } else {
                out.writeInt(-1);
                out.writeShort(ordinals.size());
                for (int i = 0; i < ordinals.size(); i++) {
                    out.writeInt(ordinals.get(i));
                    org.pangrova.protocol.catalog.PaimonReadTaskContract.memberDigest(task.getSplits(i)).writeTo(out);
                }
            }
        }));
    }

    /** The Worker compares the independently decoded allocation with the selected parent. */
    public static ByteString paimonInsert(PaimonCatalogClient.Schema row, TaskRequest task,
            String writeOutputSha256, String authorizationSha256) {
        return paimonWriterBody(row,task,writeOutputSha256,authorizationSha256,
                org.pangrova.protocol.catalog.PaimonWriteTaskContract.prefix(task));
    }

    public static ByteString paimonDelete(PaimonCatalogClient.Schema row,TaskRequest task,String output,String authorization,
            java.util.List<java.util.List<Integer>> groups,org.pangrova.protocol.catalog.PaimonMutationActions actions) {
        var prefix=org.pangrova.protocol.catalog.PaimonMutationTaskContract.prefix(task,actions);
        requirePaimonRow(row,task);
        var head=row.published().orElseThrow();
        var ordinals=new java.util.HashSet<Integer>();
        if(groups.size()!=task.getSplitsCount() || head.snapshot()!=row.parentSnapshot()) throw new SecurityException("Changed original DELETE source");
        var extra=SourceCatalogIntentCodec.encode(out->{
            out.writeLong(head.applied());out.write(HexFormat.of().parseHex(head.requestDigest()));out.writeShort(groups.size());
            for(int i=0;i<groups.size();i++){
                var members=org.pangrova.protocol.source.ExactSourceReadContract.memberRevisions(task.getSplits(i));
                if(members.size()!=groups.get(i).size()) throw new SecurityException("Wrong original bucket size");
                out.writeShort(members.size());
                for(int j=0;j<members.size();j++) {
                    int ordinal=groups.get(i).get(j);
                    if(ordinal<0 || ordinal>=head.members() || !ordinals.add(ordinal))throw new SecurityException("Foreign original member");
                    out.writeInt(ordinal);org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.memberDigest(members.get(j)).writeTo(out);
                }
            }
        });
        return paimonWriterBody(row,task,output,authorization,prefix).concat(ByteString.copyFrom(extra));
    }

    private static ByteString paimonWriterBody(PaimonCatalogClient.Schema row,TaskRequest task,String writeOutputSha256,
            String authorizationSha256,ByteString prefix) {
        var write = task.getExecutionOptions().getWrite();
        var output = write.getOutputBinding();
        var deployment = output.getConnector().getCatalog();
        if (!task.getSecurity().getPrincipal().equals(row.actor())
                || !task.getSecurity().getTenantId().equals(row.tenant())
                || !deployment.getCatalogName().equals(row.catalog())
                || !deployment.getCatalogIncarnationId().equals(row.incarnation())
                || deployment.getCatalogRevision() != row.catalogRevision()
                || !Sha256Digests.sha256Hex(output.toByteArray()).equals(writeOutputSha256)
                || !Sha256Digests.isSha256Hex(authorizationSha256) || "0".repeat(64).equals(authorizationSha256)
                || !String.join(".", row.catalog(), row.schema(), row.table()).equals(write.getTargetTable())) {
            throw new IllegalArgumentException("Changed Paimon INSERT deployment or subject");
        }
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            prefix.writeTo(out);
            out.writeLong(row.parentSnapshot());
            out.writeLong(row.authorizationRevision());
            text(out, row.catalog());
            text(out, row.incarnation());
            out.writeLong(row.catalogRevision());
            text(out, row.schema());
            text(out, row.table());
            out.writeLong(row.uuid().getMostSignificantBits());
            out.writeLong(row.uuid().getLeastSignificantBits());
            out.writeLong(row.schemaId());
            out.writeLong(row.currentReference().getMostSignificantBits());
            out.writeLong(row.currentReference().getLeastSignificantBits());
            out.write(HexFormat.of().parseHex(row.declarationSha256()));
            out.write(HexFormat.of().parseHex(row.schemaSha256()));
            out.write(HexFormat.of().parseHex(writeOutputSha256));
            out.write(HexFormat.of().parseHex(authorizationSha256));
        }));
    }

    private static ByteString binding(IcebergInputReader.Target target, IcebergInputReader.Input input,
            TaskRequest task, org.pangrova.protocol.v2.CatalogExecutionBinding deployment, ByteString prefix,
            boolean write) {
        var table = input.table();
        var snapshot = input.snapshot();
        requireUnfilteredSnapshot(input, write);
        if (!task.getSecurity().getPrincipal().equals(target.principal())
                || !task.getSecurity().getTenantId().equals(target.tenant())
                || !deployment.getCatalogName().equals(target.catalog())
                || !deployment.getCatalogIncarnationId().equals(target.incarnation())
                || deployment.getCatalogRevision() != target.catalogRevision()
                || !table.namespace().equals(target.schema()) || !table.table().equals(target.table())
                || !input.uuid().toString().equals(table.tableUuid())
                || table.headRevision() != snapshot.headRevision()) {
            throw new IllegalArgumentException("Changed Iceberg authority or projection");
        }
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            prefix.writeTo(out);
            out.writeLong(target.authorizationRevision());
            out.writeLong(target.catalogRevision());
            out.writeLong(input.uuid().getMostSignificantBits());
            out.writeLong(input.uuid().getLeastSignificantBits());
            out.writeLong(snapshot.headRevision());
            out.write(HexFormat.of().parseHex(snapshot.headSha256()));
            out.write(HexFormat.of().parseHex(input.writeProof().orElseThrow()));
            text(out, target.catalog());
            text(out, target.incarnation());
            text(out, target.schema());
            text(out, target.table());
        }));
    }

    private static void requireUnfilteredSnapshot(IcebergInputReader.Input input, boolean write) {
        if (input.writeProof().isEmpty() || !write && input.snapshot().writePolicy().isPresent()
                || input.membershipSha256().isPresent()
                || !input.unfilteredAt(Instant.now())) {
            throw new IllegalArgumentException("Changed Iceberg authority or projection");
        }
    }

    /** Sign one approved task with the enrolled Coordinator leaf and original admission commitment. */
    public static ByteString sign(ByteString selection, ReadRoute root, TaskAdmissionSealRequest seal,
            SourceIssuerIntentCodec.Owner subject, String acceptanceSha256, String workerId, long enrollmentRevision,
            Instant expiresAt, X509Certificate leaf, PrivateKey key) {
        return sign(selection, root, seal, subject, acceptanceSha256, workerId, enrollmentRevision, expiresAt, leaf, key, false);
    }

    public static ByteString sign(ByteString selection, ReadRoute root, TaskAdmissionSealRequest seal,
            SourceIssuerIntentCodec.Owner subject, String acceptanceSha256, String workerId, long enrollmentRevision,
            Instant expiresAt, X509Certificate leaf, PrivateKey key, boolean paimonCohort) {
        if (paimonCohort && (!selection.startsWith(SubmitTaskRequest.PAIMON_WRITE_PREFIX)
                || !org.pangrova.protocol.catalog.PaimonInsertRoster.extendedSelection(selection))) {
            throw new IllegalArgumentException("Missing original Paimon writer roster");
        }
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        var request = seal.getCanonicalRequestChecksum();
        if (!Sha256Digests.isSha256Hex(acceptanceSha256) || enrollmentRevision == 0
                || !expiresAt.isAfter(Instant.now()) || expiresAt.toEpochMilli() > seal.getDeadlineEpochMs()
                || !attempt.hasWorkerExecutionIdentity() || owner.getFencingToken() <= 0
                || attempt.getControlEpoch() <= 0 || request.getDigest().size() != 32
                || request.getAlgorithm() != org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256) {
            throw new IllegalArgumentException("Incomplete original task approval");
        }
        try {
            leaf.checkValidity();
            var envelope = new ByteArrayOutputStream();
            var fields = new DataOutputStream(envelope);
            if (!selection.isEmpty()) {
                if ((!SubmitTaskRequest.isIcebergRead(selection)
                        && !selection.startsWith(SubmitTaskRequest.ORDINARY_LANCE_SCALAR_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.GENERATION_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.DATASET_SNAPSHOT_SCAN_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.DATASET_BLOB_FLIGHT_PREFIX)
                        && !selection.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)
                        && !selection.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)
                        && !SubmitTaskRequest.isPaimonRead(selection)
                        && !SubmitTaskRequest.isPaimonWrite(selection)
                        && !org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(selection)
                        && !selection.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)
                        && !selection.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX))
                        || selection.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) {
                    throw new IllegalArgumentException("Invalid task selection");
                }
                selection.writeTo(fields);
            }
            text(fields, subject.tenant());
            text(fields, subject.principal());
            fields.write(HexFormat.of().parseHex(acceptanceSha256));
            text(fields, workerId);
            fields.writeLong(enrollmentRevision);
            fields.writeLong(expiresAt.toEpochMilli());
            frame(fields, leaf.getEncoded());

            var message = new ByteArrayOutputStream();
            var binding = new DataOutputStream(message);
            binding.writeBytes(paimonCohort ? "pangrova.paimon-write-cohort.v2" : domain(selection));
            binding.writeByte(0);
            frame(binding, MetaWireCodec.encodeRoute(MetaWireCodec.decodeRoute(root)).toByteArray());
            text(binding, attempt.getQueryOrJobId());
            text(binding, attempt.getTaskId());
            text(binding, owner.getOwnerId());
            text(binding, owner.getOwnerIncarnation());
            binding.writeLong(owner.getFencingToken());
            binding.writeLong(attempt.getControlEpoch());
            binding.write(Sha256Digests.sha256().digest(attempt.toByteArray()));
            request.getDigest().writeTo(binding);
            binding.write(Sha256Digests.sha256().digest(seal.toByteArray()));
            envelope.writeTo(binding);

            appendSignature(fields, message.toByteArray(), key);
            if (envelope.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) {
                throw new IllegalArgumentException("Task approval exceeds the wire limit");
            }
            return ByteString.copyFrom(envelope.toByteArray());
        } catch (GeneralSecurityException | IOException failure) {
            throw new IllegalStateException("Cannot sign the original read task", failure);
        }
    }

    static void appendSignature(DataOutputStream fields, byte[] message, PrivateKey key)
            throws GeneralSecurityException, IOException {
        int scheme = switch (key.getAlgorithm()) {
            case "RSA" -> RSA_PSS_SHA256;
            case "EC" -> ECDSA_P256_SHA256;
            case "EdDSA", "Ed25519" -> ED25519;
            default -> throw new IllegalArgumentException("Unsupported Coordinator signing key");
        };
        var signer = switch (scheme) {
            case RSA_PSS_SHA256 -> Signature.getInstance("RSASSA-PSS");
            case ECDSA_P256_SHA256 -> Signature.getInstance("SHA256withECDSA");
            case ED25519 -> Signature.getInstance("Ed25519");
            default -> throw new IllegalArgumentException("Unsupported approval scheme");
        };
        if (scheme == RSA_PSS_SHA256) {
            signer.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
        }
        signer.initSign(key);
        signer.update(message);
        byte[] signature = signer.sign();
        fields.writeShort(scheme);
        fields.writeShort(signature.length);
        fields.write(signature);
    }

    private static String domain(ByteString selection) {
        if (selection.startsWith(SubmitTaskRequest.GENERATION_PREFIX)) return "pangrova.generation-task.v1";
        if(selection.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER))return "pangrova.lance-quality-task.v1";
        if(selection.startsWith(SubmitTaskRequest.ORDINARY_LANCE_SCALAR_PREFIX))return "pangrova.lance-ordinary-scalar-task.v1";
        if(selection.startsWith(SubmitTaskRequest.DATASET_SNAPSHOT_SCAN_PREFIX))return "pangrova.dataset-ordinary-snapshot-task.v1";
        if(selection.startsWith(SubmitTaskRequest.DATASET_BLOB_FLIGHT_PREFIX))return "pangrova.dataset-blob-flight-task.v1";
        if(selection.startsWith(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX))return "pangrova.protected-lance-read-task.v1";
        if (selection.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)) {
            return "pangrova.external-lance-read-task.v1";
        }
        if (selection.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX)) return "pangrova.embedding-task.v1";
        if (selection.isEmpty()) return "pangrova.table-free-task.v1";
        if (selection.startsWith(SubmitTaskRequest.PROJECTION_PREFIX)) return "pangrova.iceberg-projected-source-read-task.v1";
        if (selection.startsWith(SubmitTaskRequest.NATIVE_TEXT_PREFIX)) return "pangrova.iceberg-native-text-read-task.v1";
        if (selection.startsWith(SubmitTaskRequest.NATIVE_ANN_PREFIX)) return "pangrova.iceberg-native-ann-read-task.v1";
        if (selection.startsWith(SubmitTaskRequest.ICEBERG_SCALAR_PREFIX)) return "pangrova.iceberg-scalar-read-task.v1";
        if (selection.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)) return "pangrova.remote-shuffle-task.v1";
        if (selection.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)) return "pangrova.lance-ordinary-task.v1";
        if (selection.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)) return "pangrova.iceberg-cdc-task.v1";
        if (selection.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)) return "pangrova.realtime-event-task.v1";
        if (selection.startsWith(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.MARKER)) return "pangrova.paimon-logical-read-task.v1";
        if (selection.startsWith(org.pangrova.protocol.catalog.PaimonQualityTaskContract.MARKER)) return "pangrova.paimon-quality-task.v1";
        if (org.pangrova.protocol.catalog.PaimonReadTaskContract.isRoster(selection)) return "pangrova.paimon-read-roster.v2";
        if (selection.startsWith(SubmitTaskRequest.PAIMON_READ_PREFIX)) return "pangrova.paimon-read-task.v1";
        if (org.pangrova.protocol.catalog.PaimonMutationTaskContract.signedOss(selection))
            return selection.startsWith(org.pangrova.protocol.catalog.PaimonMutationTaskContract.MERGE_MARKER)
                    ? "pangrova.paimon-oss-ordered-merge.v1" : "pangrova.paimon-oss-current-mutation.v1";
        if (selection.startsWith(org.pangrova.protocol.catalog.PaimonMutationTaskContract.MERGE_MARKER)) return "pangrova.paimon-ordered-merge.v1";
        if (selection.startsWith(org.pangrova.protocol.catalog.PaimonMutationTaskContract.MARKER)) return "pangrova.paimon-current-mutation.v1";
        if (selection.startsWith(SubmitTaskRequest.PAIMON_WRITE_PREFIX)) return "pangrova.paimon-write-task.v2";
        if (selection.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            return "pangrova.materialization-reader-task.v1";
        }
        if(selection.startsWith(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER))
            return "pangrova.materialization-interval-task.v1";
        if (org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(selection)) {
            return "pangrova.materialization-task.v1";
        }
        if (selection.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)) return "pangrova.iceberg-write-task.v1";
        return selection.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)
                ? "pangrova.quality-read-task.v1" : "pangrova.iceberg-read-task.v1";
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        if (value.isBlank()) throw new IllegalArgumentException("Missing task approval identity");
        frame(out, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void frame(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
