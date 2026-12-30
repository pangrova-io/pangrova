package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.net.URI;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Unresolved input for one operator-enrolled private producer. It is never a catalog lookup result. */
public record PrivatePaimonWriterSource(String tenant, String actor, String writer, String schema, String table,
        CatalogDeploymentResponse deployment, String successor) {
    public PrivatePaimonWriterSource(String tenant,String actor,String writer,String schema,String table,CatalogDeploymentResponse deployment) {
        this(tenant,actor,writer,schema,table,deployment,null);
    }
    private static final String OSS = "native.storage.oss.";
    private static final Set<String> KEYS = Set.of("type", "warehouse", OSS+"region", OSS+"endpoint",
            OSS+"path-style-access", OSS+"tls-enabled", OSS+"sse-type", OSS+"sse-kms-key-id",
            OSS+"access-key", OSS+"secret-key", OSS+"security-token", OSS+"addressing-mode");

    public PrivatePaimonWriterSource {
        for (var identifier : List.of(tenant, actor, writer, schema, table)) {
            if (identifier.isBlank() || identifier.length()>256 || identifier.chars().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Invalid original private Paimon owner");
            }
        }
        var id = UUID.fromString(writer);
        if (successor!=null) {
            var next=UUID.fromString(successor);
            if (next.version()!=4 || next.variant()!=2 || !next.toString().equals(successor) || next.equals(id)) {
                throw new IllegalArgumentException("Invalid original second Paimon writer");
            }
        }
        var raw = deployment.properties();
        if (id.version()!=4 || id.variant()!=2 || !id.toString().equals(writer)
                || !"paimon".equals(deployment.connectorProvider()) || deployment.storageContract()==null
                || !deployment.allowedTenants().equals(Set.of(tenant)) || !KEYS.containsAll(raw.keySet())
                || !ManagedPaimonCatalogProperties.usesMeta(raw) || !raw.getOrDefault("warehouse","").startsWith("oss://")) {
            throw new IllegalArgumentException("Invalid private Paimon OSS deployment");
        }
        for(var key:List.of("warehouse",OSS+"endpoint")) {
            var uri=URI.create(raw.get(key));
            if (uri.getHost()==null || uri.getUserInfo()!=null || uri.getRawQuery()!=null || uri.getRawFragment()!=null) {
                throw new IllegalArgumentException("Private Paimon input cannot contain embedded credentials");
            }
        }
        for(var key:List.of(OSS+"access-key",OSS+"secret-key",OSS+"security-token")) {
            if (key.endsWith("security-token") && !raw.containsKey(key)) continue;
            var value=raw.get(key);
            if(value==null || !value.matches("\\$\\{ENV:[A-Za-z_][A-Za-z_0-9]{0,127}\\}")) {
                throw new IllegalArgumentException("Private Paimon input requires unresolved role-local references");
            }
        }
        CatalogStorageRoutingContract.validateRaw(deployment.storageContract(), raw);
        CatalogStorageRoutingContract.ordinaryOssWriteOptions(raw);
    }

    public CatalogExecutionBinding binding() {
        return CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalogName())
                .setConnectorProvider(deployment.connectorProvider()).setCatalogIncarnationId(deployment.catalogIncarnationId())
                .setCatalogRevision(deployment.catalogRevision())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(deployment)).build();
    }

    /** This second, domain-separated token is required in addition to the original signed deployment cohort. */
    public String token() {
        var digest=Sha256Digests.sha256();
        for (var value:List.of("pangrova-private-paimon-first-writer-v1",OriginalSdkWriteQualification.cohort(binding(),tenant),
                actor,writer,schema,table)) Sha256Digests.updateUtf8Frame(digest,value);
        return OriginalSdkWriter.PAIMON_211.prefix()+HexFormat.of().formatHex(digest.digest());
    }

    public Set<String> requiredCohorts() {
        var base=OriginalSdkWriteQualification.cohort(binding(),tenant);
        if (successor==null) return Set.of(base,token());
        var digest=Sha256Digests.sha256();
        for (var value:List.of("pangrova-private-paimon-successor-v1",base,actor,writer,successor,schema,table,"1")) {
            Sha256Digests.updateUtf8Frame(digest,value);
        }
        return Set.of(base,token(),OriginalSdkWriter.PAIMON_211.prefix()+HexFormat.of().formatHex(digest.digest()));
    }
    public void requireSigned(OriginalSdkWriteQualification qualification) {
        if(qualification.writer()!=OriginalSdkWriter.PAIMON_211 || !qualification.supports(binding(),tenant)
                || !qualification.cohorts().containsAll(requiredCohorts())) throw new SecurityException("Private Paimon source is not enrolled");
    }

    public void requireTask(TaskRequest task,PaimonWriteTaskContract.Target target) {
        String query=task.getAttempt().getQueryOrJobId();
        boolean initial=writer.equals(query), next=successor!=null && successor.equals(query);
        if(target==null || !(initial && target.parentSnapshot()==0 || next && target.parentSnapshot()==1)
                || target.cohortAllocation()!=null || !schema.equals(target.schema())
                || !table.equals(target.table())
                || !actor.equals(task.getSecurity().getPrincipal()) || !tenant.equals(task.getSecurity().getTenantId())
                || !binding().equals(task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog())) {
            throw new SecurityException("Task is not the original private Paimon producer");
        }
    }

    @Override public String toString() { return "PrivatePaimonWriterSource[values omitted]"; }
}
