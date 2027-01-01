package org.pangrova.server.coordinator.http;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;

import org.pangrova.server.coordinator.http.request.RequestLimitConfig;

import java.net.InetSocketAddress;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.request.QueryStatusWaits;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorHealthResource;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource;
import org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource;
import org.pangrova.server.coordinator.http.endpoint.QueryResource;
import org.pangrova.server.coordinator.http.endpoint.QueryStatusResource;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerResource;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerRouting;
import org.pangrova.server.coordinator.http.endpoint.RequestLimitFilter;
import org.pangrova.server.coordinator.http.endpoint.StreamingResource;
import org.pangrova.server.coordinator.http.endpoint.TracingFilter;
import org.pangrova.server.coordinator.http.endpoint.WebUiResource;
import org.pangrova.server.coordinator.http.endpoint.WebUiStaticResource;
import org.pangrova.server.coordinator.http.endpoint.WorkerTelemetryResource;
import org.pangrova.protocol.rest.task.WorkerTelemetryWire;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogDeploymentResource;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestOperations;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResource;
import org.pangrova.server.coordinator.http.endpoint.catalog.OAuth2TokenResource;
import org.pangrova.server.coordinator.http.endpoint.copy.CopySourceWireLoggingPolicy;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.server.ServerProperties;
import org.glassfish.jersey.servlet.ServletContainer;

import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * Coordinator-side Jetty HTTP server lifecycle wrapper.
 * Uses Jersey ResourceConfig + ServletContainer for JAX-RS resource registration.
 */
public final class CoordinatorHttpServer {
    private volatile QueryOwnerEndpoint queryOwnerEndpoint;

    /** Max concurrent request threads for Coordinator (Requirement 50.4). */
    static final int COORDINATOR_MAX_THREADS = 256;

    private final Server server;
    private final boolean copySourceReadEnabled;

    /**
     * Primary constructor accepting a dependencies parameter object.
     * Builds a Jersey ResourceConfig, registers all JAX-RS resources/filters,
     * and mounts via ServletContainer on the Jetty context handler.
     *
     * @param port bind port (0 for random)
     * @param deps grouped dependencies for HTTP server wiring
     */
    public CoordinatorHttpServer(int port, CoordinatorHttpServerContext deps) {
        this(new InetSocketAddress(port), deps);
    }

    /** Binds the HTTP service to the exact address used by its advertised endpoint. */
    public CoordinatorHttpServer(InetSocketAddress address, CoordinatorHttpServerContext deps) {
        this(address, deps, null, null);
    }

    /** Issues query owner locations using the actual bound HTTP port. */
    public CoordinatorHttpServer(InetSocketAddress address, CoordinatorHttpServerContext deps,
            IntFunction<QueryOwnerEndpoint> ownerEndpointFactory, QueryPeerRouting queryPeers) {
        this(address, deps, ownerEndpointFactory, queryPeers, java.util.Optional.empty());
    }

    /** Enables an independent mTLS port on this server solely for the original task custody operation. */
    public CoordinatorHttpServer(InetSocketAddress address, CoordinatorHttpServerContext deps,
            IntFunction<QueryOwnerEndpoint> ownerEndpointFactory, QueryPeerRouting queryPeers,
            java.util.Optional<FileControl> fileControl) {
        checkNotNull(deps, "deps must not be null");
        if (queryPeers != null && (ownerEndpointFactory == null || deps.queryManager() == null
                || deps.authenticationManager() == null)) {
            throw new IllegalArgumentException(
                    "Query peer routing requires a local query authority and authentication");
        }
        this.copySourceReadEnabled = deps.copySourceReadResource() != null;

        ServletContextHandler handler = new ServletContextHandler();
        handler.setContextPath("/");
        this.server = EmbeddedHttpServerFactory.create(address, handler, COORDINATOR_MAX_THREADS);

        if (fileControl.isPresent() && (deps.authenticationManager() == null || deps.internalAuthSecret() == null
                || deps.internalAuthSecret().isBlank())) {
            throw new IllegalArgumentException("File receipts require existing internal service authentication");
        }
        fileControl.ifPresent(control -> control.install(server, address, handler));
        var statusWaits = new QueryStatusWaits(server.getThreadPool(), deps.metricsProvider());
        ResourceConfig config = buildResourceConfig(deps, statusWaits,
                () -> getQueryOwnerEndpoint(ownerEndpointFactory), queryPeers, fileControl.map(FileControl::custody));
        fileControl.flatMap(FileControl::externalProofResource).ifPresent(config::register);
        fileControl.flatMap(c->c.nativeSlotObserver().map(v->new org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource(c.port(),v))).ifPresent(config::register);
        fileControl.flatMap(c -> c.indexReferenceObserver().map(v -> new org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource(c.port(),v)))
                .ifPresent(config::register);
        fileControl.flatMap(control -> control.telemetry().map(receiver ->
                new WorkerTelemetryResource(control.port(), receiver))).ifPresent(config::register);
        handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
    }

    /** Reserves the real endpoint while the Coordinator prepares its execution authority. */
    public void bind() throws java.io.IOException {
        try {
            for (var connector : server.getConnectors()) ((ServerConnector) connector).open();
        } catch (java.io.IOException | RuntimeException | Error failure) {
            closeConnectors();
            throw failure;
        }
    }

    /** Starts the Jetty server. */
    public void start() throws Exception {
        if (copySourceReadEnabled) {
            CopySourceWireLoggingPolicy.requireSafeJettyLogging();
        }
        try {
            server.start();
        } catch (Exception | Error startupFailure) {
            try {
                stop();
            } catch (Exception | Error closeFailure) {
                if (startupFailure != closeFailure) startupFailure.addSuppressed(closeFailure);
            }
            throw startupFailure;
        }
    }

    /** Stops the Jetty server, including resources acquired during a failed start. */
    public void stop() throws Exception {
        // A failed bind has no started servlet context to drain gracefully.
        if (!server.isStarted()) server.setStopTimeout(0);
        try {
            server.stop();
        } finally {
            closeConnectors();
        }
    }

    /** Returns the actual bound port (useful when port=0 for random binding). */
    public int getPort() {
        return EmbeddedHttpServerFactory.getPort(server);
    }

    private void closeConnectors() {
        for (var connector : server.getConnectors()) ((ServerConnector) connector).close();
    }

    private QueryOwnerEndpoint getQueryOwnerEndpoint(IntFunction<QueryOwnerEndpoint> ownerEndpointFactory) {
        if (ownerEndpointFactory == null) return null;
        var endpoint = queryOwnerEndpoint;
        if (endpoint == null) {
            endpoint = ownerEndpointFactory.apply(getPort());
            queryOwnerEndpoint = endpoint;
        }
        return endpoint;
    }

    /** Uses the existing server, resource, token check and PKI. The public connector keeps its prior behavior. */
    public record FileControl(int port, javax.net.ssl.SSLContext tls, CoordinatorTaskResource.FileCustody custody,
            java.util.Optional<ExternalIcebergIssuedReadProofResource.OriginalRead> externalIcebergProof,
            java.util.Optional<WorkerTelemetryResource.Receiver> telemetry,
            java.util.Optional<org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource.Original> indexReferenceObserver,
            java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource.Verify> nativeSlotObserver) {
        public FileControl(int port,javax.net.ssl.SSLContext tls,CoordinatorTaskResource.FileCustody custody,
                java.util.Optional<ExternalIcebergIssuedReadProofResource.OriginalRead> externalIcebergProof,
                java.util.Optional<WorkerTelemetryResource.Receiver> telemetry,
                java.util.Optional<org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource.Original> indexReferenceObserver){
            this(port,tls,custody,externalIcebergProof,telemetry,indexReferenceObserver,java.util.Optional.empty());
        }
        public FileControl withManagedNativeObserver(org.pangrova.server.coordinator.http.endpoint.ManagedNativeSlotResource.Verify v){
            if(nativeSlotObserver.isPresent())throw new IllegalStateException("Native observer already installed");
            return new FileControl(port,tls,custody,externalIcebergProof,telemetry,indexReferenceObserver,java.util.Optional.of(v));
        }
        public FileControl(int port,javax.net.ssl.SSLContext tls,CoordinatorTaskResource.FileCustody custody,
                java.util.Optional<ExternalIcebergIssuedReadProofResource.OriginalRead> externalIcebergProof,
                java.util.Optional<WorkerTelemetryResource.Receiver> telemetry) {
            this(port,tls,custody,externalIcebergProof,telemetry,java.util.Optional.empty());
        }
        public FileControl withIndexReferenceObserver(org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceResource.Original observer) {
            if(indexReferenceObserver.isPresent())throw new IllegalStateException("Index observer already installed");
            return new FileControl(port,tls,custody,externalIcebergProof,telemetry,java.util.Optional.of(observer),nativeSlotObserver);
        }
        /** Existing production callers leave the optional private proof absent. */
        public FileControl(int port, javax.net.ssl.SSLContext tls, CoordinatorTaskResource.FileCustody custody) {
            this(port, tls, custody, java.util.Optional.empty(), java.util.Optional.empty());
        }

        public FileControl {
            org.pangrova.common.validation.Preconditions.checkPort(port, "Invalid mTLS task port");
            java.util.Objects.requireNonNull(tls);
            java.util.Objects.requireNonNull(custody);
            java.util.Objects.requireNonNull(externalIcebergProof);
            java.util.Objects.requireNonNull(telemetry);
            java.util.Objects.requireNonNull(indexReferenceObserver);java.util.Objects.requireNonNull(nativeSlotObserver);
        }

        private java.util.Optional<ExternalIcebergIssuedReadProofResource> externalProofResource() {
            return externalIcebergProof.map(verifier -> new ExternalIcebergIssuedReadProofResource(
                    port, custody, verifier));
        }

        private void install(Server server, InetSocketAddress address, ServletContextHandler handler) {
            if (address.getPort() == port) throw new IllegalArgumentException("Task mTLS port must be distinct");
            var ssl = new org.eclipse.jetty.util.ssl.SslContextFactory.Server();
            ssl.setSslContext(tls);
            ssl.setNeedClientAuth(true);
            ssl.setIncludeProtocols("TLSv1.3", "TLSv1.2");
            var https = new org.eclipse.jetty.server.HttpConfiguration();
            https.addCustomizer(new org.eclipse.jetty.server.SecureRequestCustomizer());
            var tlsFactory = new org.eclipse.jetty.server.SslConnectionFactory(ssl, "http/1.1");
            var channel = new ServerConnector(server, tlsFactory,
                    new org.eclipse.jetty.server.HttpConnectionFactory(https));
            channel.setHost(address.getHostString());
            channel.setPort(port);
            server.addConnector(channel);
            jakarta.servlet.Filter route = (request, response, chain) -> {
                boolean privatePort = request.getLocalPort() == port;
                boolean receipt = request instanceof jakarta.servlet.http.HttpServletRequest http
                        && ("/v1/task/file-custody".equals(http.getRequestURI())
                            || "/v1/task/ordinary-publication/proof".equals(http.getRequestURI())
                            || "/v1/task/ordinary-publication/complete".equals(http.getRequestURI())
                            || "/v1/task/scalar-index/proof".equals(http.getRequestURI())
                            || "/v1/task/official-index/proof".equals(http.getRequestURI())
                            || "/v1/task/realtime-event/proof".equals(http.getRequestURI())
                            || "/v1/task/realtime-history/proof".equals(http.getRequestURI())
                            || "/v1/task/paimon-original-read".equals(http.getRequestURI())
                            || "/v1/task/iceberg-original-read".equals(http.getRequestURI())
                            || (nativeSlotObserver.isPresent() && org.pangrova.metastore.client.ManagedNativeSlotLocator.PATH.equals(http.getRequestURI()))
                            || (indexReferenceObserver.isPresent() && org.pangrova.server.coordinator.http.endpoint.IndexSnapshotReferenceExchange.PATH.equals(http.getRequestURI()))
                            || (telemetry.isPresent() && WorkerTelemetryWire.PATH.equals(http.getRequestURI()))
                            || (externalIcebergProof.isPresent()
                                    && ExternalIcebergIssuedReadProofResource.PATH.equals(http.getRequestURI()))
                            || org.pangrova.protocol.rest.task.GenerationMultipartWire.PATH
                                    .equals(http.getRequestURI()));
                if ((privatePort != receipt) || (privatePort && (!request.isSecure()
                        || !"POST".equals(((jakarta.servlet.http.HttpServletRequest) request).getMethod())))) {
                    ((jakarta.servlet.http.HttpServletResponse) response)
                            .sendError(jakarta.servlet.http.HttpServletResponse.SC_NOT_FOUND);
                    return;
                }
                chain.doFilter(request, response);
            };
            handler.addFilter(new org.eclipse.jetty.servlet.FilterHolder(route), "/*",
                    java.util.EnumSet.of(jakarta.servlet.DispatcherType.REQUEST));
        }
    }

    private static ResourceConfig buildResourceConfig(CoordinatorHttpServerContext deps, QueryStatusWaits statusWaits,
            Supplier<QueryOwnerEndpoint> ownerEndpoint, QueryPeerRouting queryPeers,
            java.util.Optional<CoordinatorTaskResource.FileCustody> custody) {
        ResourceConfig config = new ResourceConfig();

        registerResources(config, deps, statusWaits, ownerEndpoint, queryPeers, custody);
        registerFilters(config, deps, queryPeers != null);
        registerInfrastructure(config);

        return config;
    }

    private static void registerResources(ResourceConfig config, CoordinatorHttpServerContext deps,
            QueryStatusWaits statusWaits, Supplier<QueryOwnerEndpoint> ownerEndpoint, QueryPeerRouting queryPeers,
            java.util.Optional<CoordinatorTaskResource.FileCustody> custody) {
        config.register(new org.pangrova.server.coordinator.http.endpoint.ServerInfoResource(
                CoordinatorHttpServer.class.getPackage().getImplementationVersion()));
        config.register(new CoordinatorTaskResource(deps.receiver(), custody));
        registerIfPresent(config, deps.healthCheckEndpoint(), CoordinatorHealthResource::new);
        registerIfPresent(config, deps.cdcHandler(), StreamingResource::new);
        if (deps.copySourceReadResource() != null) {
            if (deps.authenticationManager() == null || deps.internalAuthSecret() == null
                    || deps.internalAuthSecret().isBlank()) {
                throw new IllegalArgumentException(
                        "COPY source-read endpoint requires internal-service authentication");
            }
            config.register(deps.copySourceReadResource());
        }
        if (deps.fileSpaceFilesResource() != null) {
            if (deps.authenticationManager() == null) {
                throw new IllegalArgumentException(
                        "Files API endpoint requires user authentication");
            }
            config.register(deps.fileSpaceFilesResource());
        }
        if (deps.trainingDatasetRoutes() != null) {
            if (deps.authenticationManager() == null) {
                throw new IllegalArgumentException("Training Dataset endpoints require user authentication");
            }
            deps.trainingDatasetRoutes().register(config::register, ownerEndpoint, queryPeers);
        }
        registerStageResources(config, deps);
        registerSqlSessionResource(config, deps, queryPeers);
        if (deps.governance() != null) {
            registerIfPresent(config, deps.governance().lineage(), resource -> resource);
            registerIfPresent(config, deps.governance().measurements(), resource -> resource);
        }
        registerIfPresent(config, deps.lanceSnapshotResource(), resource -> resource);
        var queries = registerQueryResources(config, deps, statusWaits, ownerEndpoint, queryPeers);
        registerCatalogRestResources(config, deps, queries);
    }

    private static void registerStageResources(ResourceConfig config, CoordinatorHttpServerContext deps) {
        if (deps.stageImportsResource() != null || deps.stageImportSourceResource() != null) {
            if (deps.authenticationManager() == null || deps.internalAuthSecret() == null
                    || deps.internalAuthSecret().isBlank() || deps.stageImportSourceResource() == null) {
                throw new IllegalArgumentException("Stage import requires authenticated source preparation");
            }
            var source = deps.stageImportSourceResource();
            var client = deps.stageImportsResource();
            source.requireClientBinding(client);
            source.exactPublication().ifPresent(config::register);
            if (client != null) config.register(client);
            config.register(source);
        }
    }

    private static void registerSqlSessionResource(ResourceConfig config, CoordinatorHttpServerContext deps,
            QueryPeerRouting queryPeers) {
        if (deps.sqlSessionResource() == null) return;
        if (deps.authenticationManager() == null || deps.queryManager() == null || queryPeers == null) {
            throw new IllegalArgumentException(
                    "SQL session endpoint requires authenticated tenant query ownership and signed receipts");
        }
        config.register(deps.sqlSessionResource());
    }

    private static QueryResource registerQueryResources(ResourceConfig config, CoordinatorHttpServerContext deps,
            QueryStatusWaits statusWaits, Supplier<QueryOwnerEndpoint> ownerEndpoint, QueryPeerRouting queryPeers) {
        if (deps.queryManager() != null) {
            var queries = new QueryResource(deps.queryManager(), deps.profilerEndpoint(), deps.queryProfileService(),
                    new OtelExecutionTraceContextFactory(), statusWaits, ownerEndpoint, queryPeers);
            config.register(queries);
            config.register(new QueryStatusResource(deps.queryManager()));
            config.register(new WebUiResource(
                    deps.queryManager(), deps.workerManager(), deps.queryProfileService(), queries));
            config.register(new WebUiStaticResource());
            if (queryPeers != null) {
                var peer = new QueryPeerResource(queries, queryPeers, ownerEndpoint);
                config.register(peer);
                config.register((jakarta.ws.rs.container.DynamicFeature) (resource, registration) -> {
                    if (resource.getResourceClass() == QueryPeerResource.class) {
                        registration.register((jakarta.ws.rs.container.ContainerResponseFilter) peer::signResponse,
                                jakarta.ws.rs.container.ContainerResponseFilter.class);
                    }
                }, jakarta.ws.rs.container.DynamicFeature.class);
            }
            return queries;
        }
        return null;
    }

    private static void registerCatalogRestResources(ResourceConfig config, CoordinatorHttpServerContext deps,
            QueryResource queries) {
        config.register(new OAuth2TokenResource());
        var catalogs = deps.catalogs();
        if (catalogs == null || deps.authenticationManager() == null) return;
        if (catalogs.rest() != null && deps.tenantResolver() != null && deps.accessControl() != null) {
            var operations = new CatalogRestOperations(catalogs.rest(), deps.accessControl());
            config.register(new CatalogRestResource(operations, deps.tenantResolver(), (context, tenant, ddl) -> {
                if (queries == null || deps.sqlSessionResource() == null) {
                    throw new IllegalStateException("Catalog DDL requires foreground SQL session admission");
                }
                queries.submitCatalogDdl(context, deps.sqlSessionResource(), tenant, ddl);
            }));
        }
        if (catalogs.workers() != null && deps.internalAuthSecret() != null && !deps.internalAuthSecret().isBlank()) {
            config.register(new CatalogDeploymentResource(catalogs.workers()));
        }
    }

    private static void registerFilters(ResourceConfig config, CoordinatorHttpServerContext deps,
            boolean queryPeerEnabled) {
        config.register(org.pangrova.server.coordinator.http.endpoint.ApiVersionFilter.class);
        config.register(org.pangrova.server.coordinator.http.endpoint.RequestPeerAddressFilter.class);
        if (deps.workerManager() != null && (deps.authenticationManager() == null
                || deps.internalAuthSecret() == null || deps.internalAuthSecret().isBlank())) {
            throw new IllegalArgumentException("Worker control requires configured internal-service authentication");
        }
        int maxRequestsPerMinute = Integer.parseInt(
                System.getProperty("pangrova.http.max-requests-per-minute",
                        String.valueOf(RequestLimitConfig.DEFAULT_MAX_REQUESTS_PER_MINUTE)));
        config.register(new RequestLimitFilter(new RequestLimitConfig(
                RequestLimitConfig.DEFAULT_MAX_REQUEST_SIZE_BYTES, maxRequestsPerMinute)));
        if (deps.authenticationManager() != null) {
            config.register(new AuthenticationFilter(
                    deps.authenticationManager(), deps.internalAuthSecret(), queryPeerEnabled));
        }
        registerIfPresent(config, deps.tracingHttpFilter(), TracingFilter::new);
    }

    private static void registerInfrastructure(ResourceConfig config) {
        config.register(CoordinatorExceptionMapper.class);
        config.register(JacksonFeature.class);
        config.register(new ObjectMapperResolver());
        config.property(ServerProperties.WADL_FEATURE_DISABLE, true);
    }

    private static <T> void registerIfPresent(ResourceConfig config, T dep,
                                               java.util.function.Function<T, Object> factory) {
        if (dep != null) {
            config.register(factory.apply(dep));
        }
    }

    /**
     * JAX-RS ContextResolver that provides the shared ObjectMapper from JsonMapperFactory.
     * Ensures consistent JSON serialization across all JAX-RS endpoints.
     */
    private static final class ObjectMapperResolver implements ContextResolver<ObjectMapper> {
        private final ObjectMapper mapper = JsonMapperFactory.create();

        @Override
        public ObjectMapper getContext(Class<?> type) {
            return mapper;
        }
    }
}
