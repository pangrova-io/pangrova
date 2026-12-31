package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;

import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/** Test-only facade for isolated process qualification; production types and hooks stay package-private. */
public final class CoordinatorProcessQualificationSupport {
    private CoordinatorProcessQualificationSupport() {}

    public static void launch(String[] args, Consumer<CoordinatorBootstrap> started) {
        PangrovaCoordinatorMain.launch(args, started);
    }

    public static void launch(String[] args, Consumer<CoordinatorBootstrap> started,
            Consumer<CoordinatorBootstrap> configured) {
        PangrovaCoordinatorMain.launch(args, started, configured);
    }

    public static void configureIcebergCompactionObservation(CoordinatorBootstrap host,
            IcebergCompactionObservation observation) {
        host.configureIcebergCompactionObservation(observation);
    }

    public static org.pangrova.security.authentication.AuthenticationManager originalAuthentication(
            CoordinatorBootstrap host) {
        return host.originalAuthentication();
    }

    public static PaimonPrivate paimonPrivate(CoordinatorBootstrap host) {
        return new PaimonPrivate(host.getQueryManager(), host.queryOwnerEndpoint(host.getHttpPort()),
                host.runningQuery().paimonPrivateCreation());
    }

    public static final class PaimonPrivate {
        private final QueryManager manager;
        private final QueryOwnerEndpoint owner;
        private final MetaPaimonPrivateCreation source;

        private PaimonPrivate(QueryManager manager, QueryOwnerEndpoint owner, MetaPaimonPrivateCreation source) {
            this.manager = manager;
            this.owner = owner;
            this.source = source;
        }

        public CompletionStage<QuerySubmissionResult> submit(String operation, QuerySession session,
                SqlSessionState.Selection revision, ForegroundAuthenticationProof proof, String sql, UUID writer) {
            return switch (operation) {
                case "create" -> source.submit(manager, owner, session, revision, proof, sql);
                case "insert", "later-insert" -> source.submitEnrolledInsert(manager, owner, session, revision, proof,
                        sql, writer);
                case "dataset", "surviving-dataset" -> source.submitFirstDataset(manager, owner, session, revision,
                        proof, sql, writer);
                default -> throw new IllegalArgumentException("Unexpected original issuer");
            };
        }
    }
}
