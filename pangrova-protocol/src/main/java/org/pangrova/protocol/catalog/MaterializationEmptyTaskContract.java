package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskRequest;
import java.nio.ByteBuffer;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** A zero-member original Iceberg declaration is a different signed purpose,
 * never an imaginary snapshot or a literal INSERT with arbitrary data. */
@Internal
public final class MaterializationEmptyTaskContract {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'M','A','E'});
    private static final int PREFIX=4+32+32;
    private static final UUID ZERO=new UUID(0,0);
    private static final String PRIVATE_SCHEMA="__pangrova_materializations";
    private MaterializationEmptyTaskContract() {}

    public static String source(TaskRequest task) {
        if (task.getSplitsCount()!=0 || task.getResourceGrant().getObjectStoreReadBytes()<=0
                || task.getResourceGrant().getObjectStoreWriteBytes()<=0
                || !LiteralInsertTask.envelope(task,"iceberg").equals(task)) throw denied();
        var plan=ManagedReadPlan.parse(task.getSubstraitPlan());
        if (plan.getRelationsCount()!=1 || plan.getExtensionsCount()!=0 || plan.getExtensionUrnsCount()!=0
                || plan.hasAdvancedExtensions() || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var root=plan.getRelations(0).getRoot();
        var read=root.getInput().getRead();
        String source=String.join(".",read.getNamedTable().getNamesList());
        ManagedReadPlan.requireNamedTable(read,source);
        var write=task.getExecutionOptions().getWrite();
        var output=write.getOutputBinding().getConnector();
        var fields=output.getOutputHandle().getWriteColumnNamesList();
        String catalog=output.getCatalog().getCatalogName();
        if (fields.isEmpty() || !fields.equals(root.getNamesList())
                || !fields.equals(read.getBaseSchema().getNamesList()) || read.getCommon().hasEmit()
                || !catalog.equals(read.getNamedTable().getNames(0))
                || !String.join(".",catalog,PRIVATE_SCHEMA,
                        MaterializationTaskContract.candidate(task.getAttempt().getQueryOrJobId()))
                        .equals(write.getTargetTable())) throw denied();
        return source;
    }

    public static ByteString prefix(TaskRequest task) {
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX).put(MARKER.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(ProtocolChecksums.sha256(ByteString.copyFromUtf8(source(task))).getDigest().toByteArray()).array());
    }

    public record Selection(IcebergWriteTaskContract.Target output, UUID sourceUuid, String source,
            long authorizationRevision,long catalogRevision,String catalogIncarnation,
            ByteString emptyHead,ByteString emptyProof,ByteString sourceMetadataSha256) {}

    /** Local shape and binding only. Actual source emptiness is independently selected by Meta + SDK. */
    public static Selection selected(TaskRequest task,ByteString approval) {
        if (!approval.startsWith(prefix(task)) || approval.size()>SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES
                || approval.size()<PREFIX+40+6*32) throw denied();
        var b=approval.asReadOnlyByteBuffer();
        b.position(PREFIX);
        long authorization=b.getLong(),revision=b.getLong();
        var sourceUuid=new UUID(b.getLong(),b.getLong());
        var head=digest(b);
        var proof=digest(b);
        var metadata=digest(b);
        String catalog=text(b),incarnation=text(b),schema=text(b),table=text(b);
        var target=new UUID(b.getLong(),b.getLong());
        digest(b); // exact frozen refresh receipt
        var output=digest(b);
        digest(b); // original INSERT authorization
        var write=task.getExecutionOptions().getWrite();
        var deployment=write.getOutputBinding().getConnector().getCatalog();
        var source=String.join(".",catalog,schema,table);
        if (authorization<=0 || revision!=deployment.getCatalogRevision() || sourceUuid.equals(ZERO)
                || target.equals(ZERO) || sourceUuid.equals(target)
                || !catalog.equals(deployment.getCatalogName()) || !incarnation.equals(deployment.getCatalogIncarnationId())
                || !source.equals(source(task)) || !output.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(b).equals(task.getSecurity().getTenantId()) || !text(b).equals(task.getSecurity().getPrincipal())
                || b.remaining()<=32) throw denied();
        return new Selection(new IcebergWriteTaskContract.Target(target,-1,PRIVATE_SCHEMA,
                MaterializationTaskContract.candidate(task.getAttempt().getQueryOrJobId())),sourceUuid,
                source,authorization,revision,incarnation,head,proof,metadata);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected original no-snapshot materialization task");
    }
}
