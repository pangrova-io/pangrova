package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.materialization.MaterializationReadPins;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Capture;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Pin;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Query;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Released;
import org.pangrova.coordinator.materialization.MaterializationReadPins.Result;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationReaderClient;
import org.pangrova.metastore.client.MaterializationReaderClient.Observation;
import org.pangrova.metastore.client.MaterializationReaderClient.Request;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Instant;
import java.util.Objects;
import java.util.function.Function;

/** The sole host adapter from a confirmed Meta reader receipt to a query-local generation hold. */
final class MetaMaterializationReadAuthority implements MaterializationReadPins.Authority {
    @FunctionalInterface
    interface NativeRead {
        /** This is the dedicated protected Native input path, never ordinary internal-schema selection. */
        PlanningCatalog.Selection select(Request original, Observation observed, Pin pin);
    }

    private final DdlOwner owner;
    private final String acceptance;
    private final Scope scope;
    private final CoordinatorMetaCatalogAuthority.Access access;
    private final MaterializationReaderClient client;
    private final Instant deadline;
    private final NativeRead nativeRead;
    private final Function<Query, Released> terminalRetirement;
    private final java.util.Optional<Request> dependency;

    MetaMaterializationReadAuthority(DdlOwner owner, String acceptance, long publicationRevision,
            CoordinatorMetaCatalogAuthority.Access access, Instant deadline, NativeRead nativeRead,
            Function<Query, Released> terminalRetirement) {
        this(owner,acceptance,publicationRevision,access,deadline,nativeRead,terminalRetirement,java.util.Optional.empty());
    }

    MetaMaterializationReadAuthority(DdlOwner owner,String acceptance,long publicationRevision,CoordinatorMetaCatalogAuthority.Access access,
            Instant deadline,NativeRead nativeRead,Function<Query,Released> terminalRetirement,java.util.Optional<Request> dependency){
        this.owner = Objects.requireNonNull(owner);
        this.acceptance = Objects.requireNonNull(acceptance);
        this.access = Objects.requireNonNull(access);
        this.scope = new Scope(access.tenant(), access.principal(), access.revision(), publicationRevision);
        this.client = access.runtime().materializationAuthority().readers();
        this.deadline = Objects.requireNonNull(deadline);
        this.nativeRead = Objects.requireNonNull(nativeRead);
        this.terminalRetirement = Objects.requireNonNull(terminalRetirement);
        this.dependency=java.util.Objects.requireNonNull(dependency);
        dependency.ifPresent(value->{if(value.dependency().isEmpty()||!value.owner().equals(owner)||!value.acceptanceSha256().equals(acceptance)
                ||!value.scope().equals(scope))throw denied();});
    }

    Query originalOwner() {
        return new Query(owner.anchor(), acceptance, scope.tenant(), scope.principal(),
                scope.authorizationRevision(), scope.minimumPublicationRevision());
    }

    @Override public Result acquire(Query query, QualifiedTableName logical) {
        Request request = request(query, logical);
        requireLive();
        var observed = confirmed(request, client.acquire(request, deadline, access.workflow()));
        requireLive();
        return switchSelection(query, logical, observed);
    }

    @Override public PlanningCatalog.Selection readExact(Pin pin) {
        var request = request(pin.owner(), pin.capture().logical());
        var observed = requireOriginalPin(request, pin);
        var selected = nativeRead.select(request, observed, pin);
        requireOriginalPin(request, pin);
        return selected;
    }

    @Override public void requireCurrent(Pin pin) {
        requireOriginalPin(request(pin.owner(), pin.capture().logical()), pin);
    }

    @Override public Released releaseAfterTerminal(Query query) {
        requireOwner(query);
        // The query is no longer a live reader. The existing execution owner
        // retirement path must positively settle every pin in its terminal batch.
        return terminalRetirement.apply(query);
    }

    private Observation requireOriginalPin(Request request, Pin expected) {
        requireLive();
        var observed = confirmed(request, client.read(request, deadline, access.workflow()));
        if (!expected.equals(switchSelection(expected.owner(), expected.capture().logical(), observed))) throw denied();
        requireLive();
        return observed;
    }

    private Request request(Query query, QualifiedTableName logical) {
        requireOwner(query);
        var name=new Name(logical.catalog(),logical.schema(),logical.table());
        if(dependency.isPresent()){
            var exact=dependency.orElseThrow();if(!exact.logical().equals(name))throw denied();return exact;
        }
        return new Request(owner, acceptance, scope,name);
    }

    private void requireOwner(Query query) {
        if (!originalOwner().equals(query)) throw denied();
    }

    private void requireLive() {
        access.requireLive();
        if (!deadline.isAfter(Instant.now()) || access.revision() != scope.authorizationRevision()
                || !scope.tenant().equals(access.tenant()) || !scope.principal().equals(access.principal())) {
            throw denied();
        }
    }

    private static Observation confirmed(Request request, MaterializationReaderClient.Result result) {
        if (result instanceof MaterializationReaderClient.Rejected rejection) {
            throw MetaMaterializationRejection.classify(rejection.reason());
        }
        if (!(result instanceof Observation observed) || !observed.request().equals(request)) {
            throw new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                    "Materialization reader acquisition was not confirmed by MetaServer");
        }
        return observed;
    }

    private static Result switchSelection(Query query, QualifiedTableName logical, Observation observed) {
        if (observed.selection() instanceof MaterializationReaderClient.Ordinary) {
            return new MaterializationReadPins.Ordinary(query, logical);
        }
        if (observed.selection() instanceof MaterializationReaderClient.Pending) {
            return new MaterializationReadPins.Pending(query, logical);
        }
        var generation = (MaterializationReaderClient.Pinned) observed.selection();
        var capture = new Capture(logical, generation.incarnation(), generation.generation(),
                generation.generationRevision(), generation.catalogIncarnation(), generation.catalogRevision(),
                generation.tableUuid(), generation.nativeHeadRevision(), generation.nativeSnapshot(),
                generation.nativeHeadSha256(), generation.commitFingerprint(), generation.metadataLocationSha256(),
                generation.metadata().revision(), generation.metadata().contentSha256());
        return new Pin(query, capture, observed.pinId(), new QualifiedTableName(logical.catalog(),
                InternalNamespace.SCHEMA_NAME, generation.physicalTable()), observed.pinRevision(), observed.pinExpiresAt());
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Materialization reader no longer has its original confirmed query owner");
    }
}
