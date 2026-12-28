package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Action;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Committed;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Intent;
import org.pangrova.metastore.client.SemanticDefinitionAuthorityClient.Unavailable;
import org.pangrova.metastore.client.SemanticViewAuthorityClient;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Scope;
import org.pangrova.metastore.client.SemanticViewAuthorityClient.Source;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceSemanticOutcome;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.semantic.api.enums.SemanticViewValidationState;
import org.pangrova.semantic.api.publication.SemanticViewPublication;
import org.pangrova.semantic.api.version.SemanticViewVersion;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.SemanticStatement;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** One foreground statement and the original immutable-object transfer, with no replay of PUT. */
final class MetaSemanticMutation {
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(5);
    private final SemanticStatement selected;
    private final StatementExecutionContext context;
    private final MetaQueryJournalPublisher.InitialQueryEvent binding;
    private final Scope scope;
    private final MetaCallDeadline workflow;
    private final Instant deadline;
    private final SemanticDefinitionAuthorityClient coordinator;

    MetaSemanticMutation(SemanticStatement selected, StatementExecutionContext context, Scope scope) {
        this.selected = selected;
        this.context = context;
        this.scope = scope;
        binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        workflow = selected.workflow();
        deadline = List.of(selected.deadline(), binding.admissionExpiry(), binding.owner().anchor().expiresAt())
                .stream().min(Instant::compareTo).orElseThrow();
        workflow.limit(deadline);
        coordinator = selected.access().runtime().semanticDefinitionAuthority();
    }

    private void requireCurrent() {
        selected.access().requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
            throw new AccessDeniedException("Semantic View admission changed");
        }
    }

    private Intent attest(SemanticViewVersion version, List<Source> sources,
            SemanticDefinitionAuthorityClient.Operation operation) {
        requireCurrent();
        var intent = new Intent(context.queryId(), binding.owner(), binding.acceptanceSha256(), scope,
                version.id().viewName(), version.version(), version.definitionSha256(), sources, operation);
        CoordinatorMetaSqlSessionAdmission.attestSemantic(context.session().sqlSessionAdmission().orElseThrow(),
                selected.access().runtime().sourceIssuerAuthority(), intent, deadline, workflow);
        requireCurrent();
        return intent;
    }

    SourceSemanticOutcome create(SemanticViewVersion version, boolean ifNotExists, SemanticDefinitionObjects storage)
            throws IOException {
        if (!version.ownerPrincipal().equals(scope.principal())
                || version.validationState() != SemanticViewValidationState.VALIDATED) {
            throw new AccessDeniedException("Semantic View creation requires its verified original actor");
        }
        var sources = version.requireCanonicalSources().stream()
                .map(source -> new Source(source.catalog(), source.schema(), source.table()))
                .distinct().sorted(SemanticViewAuthorityClient.DEPENDENCIES).toList();
        var provider = selected.access().runtime().semanticDefinitionProvider().orElseThrow(
                () -> new IOException("Missing dedicated SemanticDefinitionProvider"));
        var actor = provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
        var prepared = storage.prepare(scope.tenant(), context.queryId(), version);
        var intent = attest(version, sources,
                new SemanticDefinitionAuthorityClient.Create(prepared.target(), ifNotExists, actor));
        var reservation = commit(coordinator, intent, new SemanticDefinitionAuthorityClient.Reserve());
        if (reservation.getExisting()) return reservation;
        requireCurrent();
        var started = provider.mutate(intent, new SemanticDefinitionAuthorityClient.Start(), deadline, workflow);
        if (started instanceof Unavailable unavailable) throw rejected(unavailable.reason());
        if (!(started instanceof SemanticDefinitionAuthorityClient.Entered entered)) {
            throw new IOException("Semantic definition transfer requires a new START");
        }
        String proof = entered.claimStart(intent, deadline, workflow);
        requireCurrent();
        var original = storage.submit(prepared, workflow);
        // The provider owns the original ACK even if foreground authorization expired during the upload.
        var custody = MetaCallDeadline.absoluteAfter(ACK_TIMEOUT);
        var ack = submitOnce(provider, intent, new SemanticDefinitionAuthorityClient.Ack(proof, original),
                custody, MetaCallDeadline.start(custody, ACK_TIMEOUT));
        requireCommitted(ack);
        requireCurrent();
        var verified = storage.read(scope.tenant(), original, version.definitionSha256(),
                workflow, this::requireCurrent);
        if (!verified.equals(version.definitionJson())) throw new IOException("Original definition differs");
        commit(provider, intent, new SemanticDefinitionAuthorityClient.Verify(proof, original));
        return commit(coordinator, intent, new SemanticDefinitionAuthorityClient.Commit(proof, original));
    }

    Optional<SemanticViewPublication> publish(SemanticViewVersion target, OptionalLong expectedEpoch,
            String publisher) {
        if (!scope.principal().equals(publisher)
                || target.validationState() != SemanticViewValidationState.VALIDATED) {
            throw new AccessDeniedException("Semantic publication requires a validated target and original publisher");
        }
        var intent = attest(target, List.of(), new SemanticDefinitionAuthorityClient.Publish(expectedEpoch));
        var result = submitOnce(coordinator, intent, new SemanticDefinitionAuthorityClient.PublishVersion(),
                deadline, workflow);
        requireCurrent();
        if (result instanceof Unavailable error && error.reason() == Reason.STALE_PUBLICATION_EPOCH) {
            return Optional.empty();
        }
        var published = requireCommitted(result);
        return Optional.of(new SemanticViewPublication(target.id(), target.version(), published.getPublicationEpoch(),
                publisher, MetaWireCodec.decodeInstant(published.getCommittedAt())));
    }

    private SourceSemanticOutcome commit(SemanticDefinitionAuthorityClient client, Intent intent, Action action) {
        requireCurrent();
        var result = submitOnce(client, intent, action, deadline, workflow);
        requireCurrent();
        return requireCommitted(result);
    }

    /** Resolve only the original request after an uncertain reply. No retransmission or new START. */
    private static SemanticDefinitionAuthorityClient.MutationResult submitOnce(
            SemanticDefinitionAuthorityClient client, Intent intent, Action action,
            Instant deadline, MetaCallDeadline workflow) {
        try {
            var result = client.mutate(intent, action, deadline, workflow);
            if (!(result instanceof Unavailable error) || error.reason() != Reason.UNAVAILABLE) return result;
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) throw failure;
        }
        workflow.requireLive();
        var resolved = client.resolve(intent, action, deadline, deadline, workflow);
        if (resolved instanceof Committed committed) return committed;
        if (resolved instanceof Unavailable error) return error;
        throw rejected(Reason.UNAVAILABLE);
    }

    private static SourceSemanticOutcome requireCommitted(SemanticDefinitionAuthorityClient.MutationResult result) {
        if (result instanceof Committed committed) return committed.receipt().getSemantic();
        if (result instanceof Unavailable error) throw rejected(error.reason());
        throw new IllegalStateException("Unexpected Semantic View transfer result");
    }

    private static PangrovaException rejected(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) throw new AccessDeniedException("Semantic View action denied");
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "Semantic View action was not confirmed: " + reason);
    }
}
