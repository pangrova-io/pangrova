// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import java.time.Instant;
import java.util.List;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.LanceOfficialBtreeSource;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole.OssBtreeEvidence;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

/** The original SQL selects its metadata, current ACL and independently named signed Workers.
 * This is not a Native command, an I/O authorization, or an index publication. */
record MetaOfficialOssBtreeOriginal(LanceOfficialBtreeSource selected,LanceDeclarationClient.Source source,
        String builder,OssBtreeEvidence producer,String observer,OssBtreeEvidence witness) {
    record Qualified(MetaOfficialOssBtreeOriginal source,org.pangrova.metastore.client.LanceOfficialBtreeClaim.Receipt receipt) {}
    private static org.pangrova.metastore.client.LanceOfficialBtreeClaim.Named named(String worker,OssBtreeEvidence e) {
        return new org.pangrova.metastore.client.LanceOfficialBtreeClaim.Named(worker,
                com.google.protobuf.ByteString.copyFrom(e.signer()),com.google.protobuf.ByteString.copyFrom(e.body()),
                com.google.protobuf.ByteString.copyFrom(e.signature()));
    }
    /** No provider dispatch follows a missing receipt or an authority change between the two selections. */
    Qualified qualify(StatementExecutionContext context,CoordinatorMetaCatalogAuthority catalogs) {
        var live=CoordinatorMetaSqlSessionAdmission.requireDdl(context);var n=selected.name();
        if(!live.owner().equals(selected.owner())||!live.acceptanceSha256().equals(selected.acceptance()))
            throw new SecurityException("Original B-tree SQL owner changed");
        var access=catalogs.compactionAccess(n.tenant(),n.principal(),n.catalog(),n.schema(),n.table());
        if(access.revision()!=n.authorizationRevision())throw new SecurityException("Original B-tree authorization changed");
        var until=java.util.stream.Stream.of(live.admissionExpiry(),live.owner().anchor().expiresAt(),access.deadline()).min(Instant::compareTo).orElseThrow();
        var roles=new org.pangrova.metastore.client.LanceOfficialBtreeClaim.Request(selected,named(builder,producer),named(observer,witness));
        var receipt=access.runtime().sourcePublicationAuthority().lanceDeclarations().qualifyOriginalOssBtree(roles,until,access.workflow());
        access.requireLive();return new Qualified(this,receipt);
    }
    static MetaOfficialOssBtreeOriginal capture(CreateIndexStatement ddl,StatementExecutionContext context,
            CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
            VerifiedDatasetDeployment.ScalarPublication release) {
        CoordinatorMetaSqlSessionAdmission.requireOriginal(ddl,context);
        var binding=CoordinatorMetaSqlSessionAdmission.requireDdl(context);var session=context.session();
        var name=SessionTableNames.resolveTableRef(ddl.tableName().parts(),session);
        var b=VerifiedDatasetDeployment.scalarPublicationCohort(release.producer());var o=VerifiedDatasetDeployment.scalarPublicationCohort(release.observer());
        if(b.provider()!=StorageType.OSS || o.provider()!=StorageType.OSS || b.segments()!=1 || o.segments()!=1 ||
                b.workerId().equals(o.workerId()) || !binding.subject().tenant().equals(session.userIdentity().attributes().getOrDefault("tenant_id",session.tenantId())))
            throw new SecurityException("Original OSS B-tree requires distinct qualified Worker roles");
        var build=release.producer().originalOssBtreeEvidence(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,b.workerId());
        var observe=release.observer().originalOssBtreeEvidence(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,o.workerId());
        // The established table-target SELECT+ALTER gate is neither INSERT nor a schema-wide privilege.
        var access=catalogs.compactionAccess(binding.subject().tenant(),binding.subject().principal(),name.catalog(),name.schema(),name.table());
        var current=access.catalog(name.catalog()).orElseThrow();projection.requireCurrent(access.tenant(),List.of(current));
        var deployment=new SourceCatalogDeployment(current.name(),current.incarnationId(),current.revision());
        CatalogDescriptor catalog=projection.requireLancePublication(deployment,access.tenant());
        var target=new LanceDeclarationClient.Name(access.tenant(),access.principal(),access.revision(),name.catalog(),current.incarnationId(),
                current.revision(),name.schema(),name.table());
        long version=Long.parseLong(ddl.properties().get("snapshot"));
        var original=new LanceOfficialBtreeSource.Logical(binding.owner(),binding.acceptanceSha256(),target,ddl.indexName(),version);
        var runtime=access.runtime();var api=runtime.sourcePublicationAuthority().lanceDeclarations();
        Instant until=java.util.stream.Stream.of(binding.admissionExpiry(),binding.owner().anchor().expiresAt(),access.deadline()).min(Instant::compareTo).orElseThrow();
        CoordinatorMetaSqlSessionAdmission.attestOssBtree(context,ddl,original,runtime.sourceIssuerAuthority(),until,access.workflow());
        var actor=runtime.sourceActor(until);var physical=api.locateOriginalOssBtree(actor,original,until,access.workflow());
        if(!physical.source().exactStorageScopeSha256().equals(OrdinaryPublicationStorage.declarationScope(catalog,physical.source().datasetUri())))
            throw new SecurityException("Original OSS B-tree deployment scope changed");
        var captured=api.originalOssBtree(actor,physical,until,access.workflow());var hash=captured.head().parent().orElseThrow().manifest().sha256();
        if(!release.producer().acceptance().acceptanceSha256().equals(hash) || !release.observer().acceptance().acceptanceSha256().equals(hash)
                || !binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context)) || !projection.requireLancePublication(deployment,access.tenant()).equals(catalog))
            throw new SecurityException("Original positive OSS manifest or SQL authority changed");
        access.requireLive();
        return new MetaOfficialOssBtreeOriginal(physical,captured,b.workerId(),build,o.workerId(),observe);
    }
}
