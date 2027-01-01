package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.testing.testkit.MetaFixtureProcess;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import org.pangrova.server.coordinator.bootstrap.MetaExternalReadFixture;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pangrova.testing.testkit.MetaShuffleAuthority;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/** Per-suite MetaServer and scoped private routes shared only by the enrolled processes. */
final class ProcessMetaAuthority implements AutoCloseable {
    private static final String MAIN = "org.pangrova.metastore.client.LiveProcessAuthority";
    private final Path work;
    private final Process process;
    private final DataInputStream replies;
    private final DataOutputStream commands;
    private final IndependentStageStorage objects;
    private final ObjectLocation queryJournal;
    private final boolean ownsObjects;
    private final String frameScope;
    enum Role { QUERY, COMBINED, MAINTENANCE, WORKER }

    record ShuffleIdentity(Path certificate, Path root) {}
    record ShuffleDeployment(MetaShuffleAuthority.Deployment deployment, Path trust) {}

    private final Optional<ShuffleDeployment> shuffle;
    private static final String NATIVE_OBSERVER = "native-observer-process-coordinator";
    private static final String NATIVE_WRITER = "local-process-coordinator";
    private final IndependentNativeQualification nativeRelease;
    private Process nativeWriter;
    private Process nativeObserver;
    private int nativeStep;
    private final boolean applicationIdentity;
    boolean requiresApplicationIdentity() { return applicationIdentity; }

    ShuffleDeployment shuffle() {
        return shuffle.orElseThrow(() -> new IllegalStateException("No enrolled Shuffle service"));
    }

    record Features(boolean combined, boolean streams, boolean materializations, boolean generated,
            Optional<ShuffleIdentity> shuffle, Optional<Path> applicationRoot) {
        void write(DataOutputStream out, Path shuffleTrust) throws IOException {
            out.writeBoolean(combined);
            out.writeBoolean(streams);
            out.writeBoolean(materializations);
            out.writeBoolean(generated);
            out.writeBoolean(applicationRoot.isPresent());
            if (applicationRoot.isPresent()) out.writeUTF(applicationRoot.orElseThrow().toRealPath().toString());
            if (shuffle.isPresent()) {
                var service = shuffle.orElseThrow();
                out.writeUTF(service.certificate().toAbsolutePath().toString());
                out.writeUTF(service.root().toAbsolutePath().toString());
                out.writeUTF(shuffleTrust.toString());
            }
        }
    }

    private final Map<String, String> routes = new HashMap<>();
    private final Map<String, String> catalogWrites = new HashMap<>();
    private final Map<String, String> catalogReads = new HashMap<>();

    ProcessMetaAuthority(Path directory, IndependentStageStorage storage, ProcessSecurityAuthority principals,
            Features features) throws Exception {
        work = Files.createTempDirectory(directory, "meta-").toRealPath();
        nativeRelease = principals.nativeRelease(features);
        applicationIdentity = features.applicationRoot().isPresent() || features.shuffle().isPresent();
        ownsObjects = storage == null;
        objects = ownsObjects ? new IndependentStageStorage() : storage;
        Process started = null;
        ObjectLocation config;
        try {
            try (var trust = objects.trustSdkInIsolatedJvm();
                    var sts = StsClient.builder().endpointOverride(objects.directEndpoint()).region(Region.US_EAST_1)
                            .credentialsProvider(objects.credentials()).build()) {
                var frame = route(sts, "source-frame", routes, false);
                frameScope = frame.revisionScopeSha256();
                var catalog = route(sts, "catalog-config", catalogWrites, false);
                var reader = route(sts, "catalog-config", catalogReads, true);
                if (!reader.revisionScopeSha256().equals(catalog.revisionScopeSha256())) {
                    throw new IOException("Catalog reader and writer scopes differ");
                }
                config = catalog;
                var journal = route(sts, "query-journal", routes, false);
                queryJournal = journal;
                var args = new java.util.ArrayList<>(List.of(frame.revisionScopeSha256(), catalog.revisionScopeSha256(),
                        journal.revisionScopeSha256(), journal.baseKey()));
                if (principals.paimonFirstRead().isPresent()) args.add("paimon-first-read");
                if (principals.icebergFirstRead().isPresent()) args.add("iceberg-ordinary-first");
                principals.indexRetirement().ifPresent(p->args.addAll(p.publicStartup()));
                if (features.shuffle().isPresent()) args.add("shuffle-fleet");
                started = MetaFixtureProcess.start(work, MAIN, args.toArray(String[]::new));
            }
            process = started;
            replies = new DataInputStream(process.getInputStream());
            commands = new DataOutputStream(process.getOutputStream());
            var shuffleTrust = work.resolve("shuffle-trust.pem");
            features.write(commands, shuffleTrust);
            if (nativeRelease != null) {
                byte[] release = nativeRelease.releaseSha256();
                if (release.length != 32) throw new IOException("Invalid Native qualification release digest");
                commands.write(release);
            }
            principals.writeRoster(commands);
            commands.flush();
            if (principals.paimonFirstRead().isPresent()) {
                principals.paimonFirstRead().orElseThrow().install(config, objects, replies, commands, process);
            } else if (principals.icebergFirstRead().isPresent()) {
                principals.icebergFirstRead().orElseThrow().install(config, objects, replies, commands, process);
            }
            if (features.shuffle().isPresent()) {
                response();
                shuffle = Optional.of(new ShuffleDeployment(MetaShuffleAuthority.Deployment.read(replies), shuffleTrust));
            } else {
                shuffle = Optional.empty();
            }
        } catch (Exception | Error failure) {
            if (started != null) started.destroyForcibly();
            if (ownsObjects) {
                try {
                    objects.close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    private ObjectLocation route(StsClient sts, String purpose, Map<String, String> settings, boolean readOnly) {
        String key = "private/" + purpose;
        String bucket = objects.sourceBucket();
        String resource = "arn:aws:s3:::" + bucket;
        String role = "meta-" + purpose + (readOnly ? "-reader" : "");
        var actions = readOnly ? List.of("s3:GetObject", "s3:GetObjectVersion")
                : List.of("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion",
                        "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts");
        var grants = new java.util.ArrayList<Map<String, Object>>();
        grants.add(Map.of("Effect", "Allow", "Action", actions, "Resource", List.of(resource + "/" + key + "/*")));
        grants.add(Map.of("Effect", "Allow", "Action", List.of("s3:GetBucketVersioning", "s3:GetBucketLocation"),
                "Resource", List.of(resource)));
        if (!readOnly) {
            grants.add(Map.of("Effect", "Allow", "Action", List.of("s3:ListBucket", "s3:ListBucketVersions"),
                    "Resource", List.of(resource), "Condition", Map.of("StringLike", Map.of("s3:prefix", key + "/*"))));
        }
        String policy = JsonMapperFactory.shared().valueToTree(
                Map.of("Version", "2012-10-17", "Statement", grants)).toString();
        var token = sts.assumeRole(request -> request.roleArn("arn:aws:iam::123456789012:role/" + role)
                .roleSessionName(role).durationSeconds(1800).policy(policy)).credentials();
        var credentials = Map.of("access-key-id", token.accessKeyId(), "secret-access-key", token.secretAccessKey(),
                "session-token", token.sessionToken());
        var options = Map.of("path-style-access", "true", "sse-type", "AES256", "expected-bucket-owner", "123456789012");
        String base = "meta." + purpose + "-provider.storage.";
        String uri = "s3://" + bucket + "/" + key;
        String endpoint = objects.directEndpoint().toString();
        settings.put(base + "root-uri", uri);
        settings.put(base + "provider", "S3");
        settings.put(base + "scope-name", purpose);
        settings.put(base + "region", "us-east-1");
        settings.put(base + "endpoint", endpoint);
        settings.put(base + "expected-owner", options.get("expected-bucket-owner"));
        settings.put(base + "sse-type", options.get("sse-type"));
        settings.put(base + "path-style-access", "true");
        credentials.forEach((property, value) -> settings.put(base + property, value));
        return ObjectLocation.forRoot(purpose, StorageType.S3, uri, endpoint, "us-east-1", credentials, options);
    }

    List<String> trust() {
        return objects.jvmOptions();
    }

    IndependentNativeQualification nativeRelease() {
        return java.util.Objects.requireNonNull(nativeRelease, "No original Native release");
    }

    synchronized IndependentNativeQualification.Result nativeQualification(String writer, String observer,
            IndependentNativeQualification.Request body) throws IOException {
        if (nativeRelease == null || !NATIVE_OBSERVER.equals(observer) || !NATIVE_WRITER.equals(writer)
                || body.step() != nativeStep + 1 || body.step() > 6
                || nativeWriter == null || !nativeWriter.isAlive()
                || nativeObserver == null || !nativeObserver.isAlive() || nativeWriter.pid() == nativeObserver.pid()) {
            throw new IOException("Different original Native participants");
        }
        commands.write(95);
        commands.writeUTF(writer);
        commands.writeUTF(observer);
        body.write(commands);
        commands.flush();
        response();
        var result = IndependentNativeQualification.Result.read(replies);
        if (result.step() != body.step() || !nativeWriter.isAlive() || !nativeObserver.isAlive()) {
            throw new IOException("Unexpected Native qualification step or process exit");
        }
        nativeStep = result.step();
        return result;
    }

    synchronized void retireNativeWriter(String writer, Path previousCertificateChain) throws Exception {
        if (nativeRelease == null || nativeStep != 4 || !NATIVE_WRITER.equals(writer)
                || nativeWriter == null || nativeWriter.isAlive() || nativeObserver == null || !nativeObserver.isAlive()) {
            throw new IOException("Expected the original stopped Native writer");
        }
        byte[] leaf;
        try (var input = Files.newInputStream(previousCertificateChain)) {
            var cert = java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(input);
            leaf = java.security.MessageDigest.getInstance("SHA-256").digest(cert.getEncoded());
        }
        // Consume the single transition before dispatch. Never resend a retirement after a lost IPC reply.
        nativeWriter = null;
        commands.write(96);
        commands.writeUTF(writer);
        commands.write(leaf);
        commands.flush();
        response();
        if (!java.util.Arrays.equals(leaf, replies.readNBytes(32))) {
            throw new IOException("Different retired Native writer");
        }
    }

    private void response() throws IOException {
        long start = System.nanoTime();
        while (replies.available() == 0) {
            try {
                if (System.nanoTime() - start >= Duration.ofMinutes(3).toNanos()
                        || process.waitFor(25, TimeUnit.MILLISECONDS)) {
                    throw new IOException("Meta process deployment failed. See " + work.resolve("authority.log"));
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted during Meta process deployment", interrupted);
            }
        }
    }

    record Placement(long registrationRevision, org.pangrova.protocol.meta.v1.WorkerRegistration registration) {}

    synchronized Placement ready(String coordinator, String worker) throws IOException {
        commands.write(4);
        commands.writeUTF(coordinator);
        commands.writeUTF(worker);
        commands.flush();
        response();
        if (!replies.readBoolean()) return null;
        long revision = replies.readLong();
        var record = org.pangrova.protocol.meta.v1.WorkerRegistration.parseDelimitedFrom(replies);
        if (record == null || revision <= 0 || !record.getIdentity().getWorkerId().equals(worker)) {
            throw new IOException("Invalid Worker placement response");
        }
        return new Placement(revision, record);
    }

    synchronized ProcessCompactionPage settled(String coordinator, java.util.UUID table,
            java.util.UUID run, long epoch, long ordinal) throws IOException {
        commands.write(61);
        commands.writeUTF(coordinator);
        commands.writeUTF(table.toString());
        commands.writeUTF(run.toString());
        commands.writeLong(epoch);
        commands.writeLong(ordinal);
        commands.flush();
        response();
        return ProcessCompactionPage.read(replies, objects, frameScope, table, run, epoch, ordinal);
    }

    synchronized ProcessPaimonCatalog.Cut paimon(String coordinator,
            org.pangrova.connector.api.metadata.SourceCatalogDeclaration declaration,
            org.pangrova.connector.api.metadata.SourceTableKey key, long snapshot,String privateOwner) throws IOException {
        var deployment = declaration.deployment();
        commands.write(60);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(key.tenant());
        commands.writeUTF(deployment.catalog());
        commands.writeUTF(deployment.incarnation());
        commands.writeLong(deployment.revision());
        commands.writeUTF(key.table().schema());
        commands.writeUTF(key.table().table());
        commands.writeLong(snapshot);
        commands.writeUTF(privateOwner==null ? "" : privateOwner);
        commands.flush();
        response();
        if (privateOwner!=null && !replies.readBoolean()) throw new SecurityException("Private original holder denied by Meta");
        return ProcessPaimonCatalog.read(replies, declaration, key, snapshot);
    }

    record Catalog(String provider, String incarnation, long revision) {}

    synchronized java.util.Optional<ProcessPublication> publication(String coordinator, String name)
            throws IOException {
        target(41, coordinator, name);
        return ProcessPublication.read(replies);
    }

    synchronized org.pangrova.metastore.client.MaterializationAuthorityClient.Physical materializationPhysical(
            String coordinator,String name,java.util.UUID expected)throws IOException{
        var parts=name.split("[.]",-1);
        if(parts.length!=3)throw new IllegalArgumentException("Expected qualified logical materialization");
        commands.write(72);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        for(var part:parts)commands.writeUTF(part);
        commands.writeUTF(expected.toString());
        commands.flush();
        response();
        var wire=org.pangrova.protocol.meta.v1.MaterializationPhysicalObservation.parseDelimitedFrom(replies);
        if(wire==null)throw new IOException("Missing original Native publication");
        var physical=org.pangrova.metastore.client.MaterializationAuthorityClient.decodePhysicalOriginal(wire);
        if(!physical.generation().generation().equals(expected)
                ||!wire.getTenant().equals(ProcessSecurityAuthority.TENANT)
                ||!wire.getPrincipal().equals(ProcessSecurityAuthority.USER)
                ||!String.join(".",wire.getSelection().getCatalog(),wire.getSelection().getSchema(),
                        wire.getSelection().getName()).equals(name))throw new IOException("Changed original publication");
        return physical;
    }

    synchronized org.pangrova.metastore.client.MaterializationAuthorityClient.Retained materializationRetained(
            String coordinator,String name,java.util.UUID expected)throws IOException{
        var parts=name.split("[.]",-1);
        if(parts.length!=3)throw new IllegalArgumentException("Expected qualified logical materialization");
        commands.write(76);commands.writeUTF(coordinator);commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);for(var part:parts)commands.writeUTF(part);
        commands.writeUTF(expected.toString());commands.flush();response();
        var wire=org.pangrova.protocol.meta.v1.MaterializationRetainedObservation.parseDelimitedFrom(replies);
        if(wire==null)throw new IOException("Missing retained source publication");
        var original=org.pangrova.metastore.client.MaterializationAuthorityClient.decodeRetainedOriginal(wire);
        if(!original.generation().equals(expected)||!wire.getTenant().equals(ProcessSecurityAuthority.TENANT)
                ||!wire.getPrincipal().equals(ProcessSecurityAuthority.USER)||!String.join(".",wire.getSelection().getCatalog(),
                wire.getSelection().getSchema(),wire.getSelection().getName()).equals(name))throw new IOException("Changed retained source publication");
        return original;
    }

    synchronized org.pangrova.metastore.client.MaterializationAuthorityClient.PinState materializationPinState(
            String coordinator,String name,String execution,java.util.UUID generation,
            java.util.Optional<org.pangrova.metastore.client.MaterializationAuthorityClient.PinState> prior)throws IOException{
        var parts=name.split("[.]",-1);
        if(parts.length!=3)throw new IllegalArgumentException("Expected qualified logical materialization");
        commands.write(79);commands.writeUTF(coordinator);commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);for(var part:parts)commands.writeUTF(part);
        commands.writeUTF(execution);commands.writeUTF(generation.toString());commands.writeBoolean(prior.isPresent());
        if(prior.isPresent())prior.orElseThrow().wire().writeDelimitedTo(commands);
        commands.flush();response();
        var wire=org.pangrova.protocol.meta.v1.MaterializationPinStateObservation.parseDelimitedFrom(replies);
        if(wire==null)throw new IOException("Missing original query reader pin");
        var pin=org.pangrova.metastore.client.MaterializationAuthorityClient.decodePinOriginal(wire);
        if(!pin.execution().equals(execution)||!pin.generation().equals(generation)
                ||!pin.tenant().equals(ProcessSecurityAuthority.TENANT)||!pin.principal().equals(ProcessSecurityAuthority.USER)
                ||!String.join(".",pin.logical().catalog(),pin.logical().schema(),pin.logical().table()).equals(name)
                ||prior.isEmpty()&&pin.released())throw new IOException("Changed original query reader pin");
        if(prior.isPresent()&&(!prior.orElseThrow().wire().getCanonicalReaderIntent().equals(wire.getCanonicalReaderIntent())
                ||prior.orElseThrow().pinRevision()!=pin.pinRevision()))throw new IOException("Changed original acquired pin");
        return pin;
    }

    /** Independent official provider GET by exact object version only, never latest/HEAD or local catalog. */
    byte[] readMaterializationObject(String uri,ExactObjectRevision ref,String digest)throws IOException{
        if(ref.provider()!=StorageType.S3 ||ref.sizeBytes()<=0||ref.sizeBytes()>64L*1024*1024
                ||!ref.matchesLocation(uri,ref.sizeBytes()))throw new IOException("Unsupported original physical receipt");
        var location=org.pangrova.common.file.StorageObjectScope.canonical("s3",uri);
        var response=objects.objects().getObjectAsBytes(software.amazon.awssdk.services.s3.model.GetObjectRequest.builder()
                .bucket(location.getRawAuthority()).key(ref.objectKey()).versionId(ref.versionId()).build());
        var body=response.asByteArray();
        if(!ref.versionId().equals(response.response().versionId()) ||body.length!=ref.sizeBytes()
                ||!org.pangrova.common.crypto.Sha256Digests.sha256Hex(body).equals(digest)){
            throw new IOException("Materialization READ differed from original provider version");
        }
        return body;
    }

    synchronized org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation eventHead(
            String coordinator, String name) throws IOException {
        target(42, coordinator, name);
        var result = org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation.parseDelimitedFrom(replies);
        if (result == null) throw new IOException("Missing event head");
        return result;
    }

    private void target(int command, String coordinator, String name) throws IOException {
        var parts = name.split("[.]", -1);
        if (parts.length != 3) throw new IllegalArgumentException("A qualified target is required");
        commands.write(command);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        for (var part : parts) commands.writeUTF(part);
        commands.flush();
        response();
    }

    synchronized java.util.Optional<ProcessStream> stream(String coordinator, String name, String through)
            throws IOException {
        commands.write(40);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(name);
        commands.writeUTF(through);
        commands.flush();
        response();
        return ProcessStream.read(replies);
    }

    record ModelGrant(String catalog, String privilege, boolean withGrantOption) {}

    synchronized List<ModelGrant> modelGrants(String coordinator) throws IOException {
        commands.write(50);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF("spec_catalog");
        commands.flush();
        response();
        int count = replies.readInt();
        if (count < 0 || count > 4096) throw new IOException("Invalid model grant count");
        var grants = new java.util.ArrayList<ModelGrant>();
        for (int i = 0; i < count; i++) {
            grants.add(new ModelGrant(replies.readUTF(), replies.readUTF(), replies.readBoolean()));
        }
        return List.copyOf(grants);
    }

    synchronized Catalog catalog(String coordinator, String name) throws IOException {
        commands.write(5);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(name);
        commands.flush();
        response();
        return new Catalog(replies.readUTF(), replies.readUTF(), replies.readLong());
    }

    synchronized org.pangrova.file.api.profile.StorageProfileRevision createProfile(String coordinator,
            org.pangrova.filesystem.api.profile.StorageProfile profile) throws IOException {
        if (!profile.credentials().isEmpty() || profile.options().size() > 65535) {
            throw new IllegalArgumentException("A bounded, non-secret profile is required");
        }
        commands.write(20);
        commands.writeUTF(coordinator);
        commands.writeUTF(profile.name());
        commands.writeUTF(profile.type().name());
        commands.writeUTF(profile.bucket());
        commands.writeUTF(profile.prefix());
        commands.writeUTF(profile.endpoint());
        commands.writeUTF(profile.region());
        commands.writeShort(profile.options().size());
        for (var entry : profile.options().entrySet()) {
            commands.writeUTF(entry.getKey());
            commands.writeUTF(entry.getValue());
        }
        commands.flush();
        response();
        return new org.pangrova.file.api.profile.StorageProfileRevision(profile, replies.readUTF(), replies.readLong());
    }

    synchronized org.pangrova.file.api.space.FileSpace stage(String coordinator,
            String catalog, String schema, String name) throws IOException {
        commands.write(21);
        commands.writeUTF(coordinator);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(name);
        commands.flush();
        response();
        return new org.pangrova.file.api.space.FileSpace(java.util.UUID.fromString(replies.readUTF()),
                org.pangrova.file.api.enums.FileSpaceType.STAGE, catalog, schema, name,
                replies.readBoolean(), replies.readUTF(), replies.readUTF(), replies.readUTF(),
                replies.readBoolean(), replies.readUTF(), replies.readUTF(),
                java.time.Instant.parse(replies.readUTF()), java.time.Instant.parse(replies.readUTF()));
    }

    record OriginalLance(java.util.UUID table, AcceptedSourceSnapshot reference, long rows, ExactReceipt manifest,
            List<ExactReceipt> members) {}

    java.util.Optional<byte[]> externalRegistration(String coordinator, String catalog,
            String schema, String table) throws IOException {
        return originalRegistration(coordinator, catalog, schema, table).map(MetaExternalReadFixture::evidence);
    }

    /** Exact physical receipt from an independently enrolled process; missing, denied and expired are never materialized. */
    synchronized org.pangrova.metastore.client.RetainedIcebergOriginalRead retainedIcebergOriginal(String coordinator,
            SourceCatalogDeployment deployment,String schema,String table,java.util.UUID uuid,long head,long snapshot)throws IOException{
        commands.write(91);
        for(var field:List.of(coordinator,ProcessSecurityAuthority.USER,ProcessSecurityAuthority.TENANT,deployment.catalog(),
                schema,table,deployment.incarnation()))commands.writeUTF(field);
        commands.writeLong(deployment.revision());commands.writeUTF(uuid.toString());commands.writeLong(head);commands.writeLong(snapshot);
        commands.flush();response();
        long acl=replies.readLong();var expires=java.time.Instant.ofEpochSecond(replies.readLong(),replies.readInt());
        int count=replies.readInt();if(count<=0||count>48*1024)throw new IOException("Invalid retained Iceberg original size");
        var data=replies.readNBytes(count);if(data.length!=count||!java.time.Instant.now().isBefore(expires))
            throw new IOException("Original Iceberg projection expired or truncated");
        var query=org.pangrova.metastore.client.RetainedIcebergOriginalRead.selection(schema,table,uuid,deployment.incarnation(),
                deployment.revision(),head,snapshot,acl);
        return org.pangrova.metastore.client.RetainedIcebergOriginalRead.decode(
                com.google.protobuf.ByteString.copyFromUtf8("system/security-source-publication/v1"),query,
                org.pangrova.protocol.meta.v1.ManagedIcebergRetainedOriginal.parseFrom(data),expires);
    }

    /** Current catalog pointer only; unlike operation 26 this is not an original object receipt. */
    record IcebergCatalogPointer(SourceCatalogDeployment deployment, java.util.UUID table, String root,
            String metadataUri, long headRevision) {}

    synchronized IcebergCatalogPointer icebergCatalogPointer(String coordinator, String catalog, String schema,
            String table) throws IOException {
        return findIcebergCatalogPointer(coordinator,catalog,schema,table).orElseThrow(()->new IOException("No original accepted Iceberg table"));
    }

    synchronized java.util.Optional<IcebergCatalogPointer> findIcebergCatalogPointer(String coordinator,String catalog,String schema,String table)throws IOException{
        commands.write(27);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        if(!replies.readBoolean())return java.util.Optional.empty();
        var deployment = new SourceCatalogDeployment(catalog, replies.readUTF(), replies.readLong());
        var uuid = java.util.UUID.fromString(replies.readUTF());
        String root = replies.readUTF();
        String metadata = replies.readUTF();
        long revision = replies.readLong();
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(root);
        org.pangrova.common.file.StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                root + "/metadata", metadata);
        if (uuid.equals(new java.util.UUID(0, 0)) || revision <= 0) throw new IOException("Invalid Iceberg head");
        return java.util.Optional.of(new IcebergCatalogPointer(deployment, uuid, root, metadata, revision));
    }

    record IcebergHead(org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            java.util.UUID table, long snapshot, long revision, String digest, String root,
            ExactReceipt metadata, List<ExactReceipt> members) {}

    /** Actual enrolled read, on the same deployment, table UUID, snapshot, original head and publication. */
    synchronized org.pangrova.metastore.client.NativeIndexAcceptance.Cut nativeIndex(String coordinator,String fqn,String name)throws IOException {
        var parts=fqn.split("\\.",-1);if(parts.length!=3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank))
            throw new IOException("A three-part Native source is required");
        var head=iceberg(coordinator,parts[0],parts[1],parts[2]);
        commands.write(69);
        for(var part:List.of(coordinator,ProcessSecurityAuthority.USER,ProcessSecurityAuthority.TENANT,parts[0],parts[1],parts[2],name,
                head.deployment().incarnation()))commands.writeUTF(part);
        commands.writeLong(head.deployment().revision());commands.writeUTF(head.table().toString());
        commands.writeLong(head.revision());commands.writeLong(head.snapshot());commands.writeUTF(head.digest());commands.flush();response();
        return org.pangrova.metastore.client.NativeIndexAcceptance.read(replies);
    }

    synchronized java.util.Map<String,Object> retirementDelegate(String coordinator,String configuration,byte[] body,byte[] sig)throws IOException{
        if(body.length==0||body.length>4096||sig.length!=64)throw new IOException("Invalid measured exact-retirement release");
        commands.write(85);commands.writeUTF(coordinator);commands.writeUTF(configuration);commands.writeShort(body.length);
        commands.write(body);commands.write(sig);commands.flush();response();
        var grant=new java.util.HashMap<String,Object>();
        for(String k:List.of("policy","tenant","root","configuration","coordinator","incarnation","certificate","enrollment","start","end","signer","signature")){
            var v=replies.readUTF();grant.put(k,k.equals("enrollment")?Long.parseLong(v):v);
        }
        if(!configuration.equals(grant.get("configuration"))||!coordinator.equals(grant.get("coordinator")))throw new IOException("Foreign retirement enrollment");
        return java.util.Map.copyOf(grant);
    }

    record SealedIndexObject(String key,String version,String grade,String reason,java.time.Instant witnessed){}
    synchronized org.pangrova.metastore.client.IndexObservationWire.Directory indexDirectory(
            String coordinator, String fqn, String indexName) throws IOException {
        var parts = fqn.split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IOException("A three-part index source is required");
        }
        commands.write(93);
        for (var value : List.of(coordinator, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.TENANT,
                parts[0], parts[1], parts[2], indexName)) commands.writeUTF(value);
        commands.flush();
        response();
        return org.pangrova.metastore.client.IndexObservationWire.readDirectory(replies);
    }

    synchronized org.pangrova.metastore.client.IndexObservationWire.Retained indexRetained(String coordinator,
            String fqn, String indexId, int generation) throws IOException {
        var parts = fqn.split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IOException("A three-part index source is required");
        }
        commands.write(94);
        for (var value : List.of(coordinator, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.TENANT,
                parts[0], parts[1], parts[2], indexId)) commands.writeUTF(value);
        commands.writeInt(generation);
        commands.flush();
        response();
        return org.pangrova.metastore.client.IndexObservationWire.readRetained(replies);
    }

    synchronized java.util.Optional<List<SealedIndexObject>> sealedText(String coordinator,org.pangrova.metastore.client.NativeIndexAcceptance.Cut cut)throws IOException{
        var h=cut.header();var p=h.publication().orElseThrow();var scope=h.scope();
        commands.write(86);for(String v:List.of(coordinator,scope.tenant(),scope.principal(),scope.catalog(),scope.schema(),scope.table(),scope.incarnation()))commands.writeUTF(v);
        commands.writeLong(scope.catalogRevision());commands.writeUTF(h.table().toString());commands.writeUTF(h.row().id().toString());
        commands.writeInt(h.row().generation());commands.writeUTF(p.originalSha256());commands.writeUTF(p.publication().manifest());
        commands.writeUTF(p.job());commands.writeShort(cut.ranks().size());commands.flush();response();
        if(!replies.readBoolean())return java.util.Optional.empty();int count=replies.readUnsignedShort();
        if(count==0||count>cut.ranks().size()*3)throw new IOException("Malformed sealed original index audit");
        var objects=new java.util.ArrayList<SealedIndexObject>();
        for(int i=0;i<count;i++)objects.add(new SealedIndexObject(replies.readUTF(),replies.readUTF(),replies.readUTF(),
                replies.readUTF(),java.time.Instant.parse(replies.readUTF())));
        return java.util.Optional.of(List.copyOf(objects));
    }

    synchronized java.util.Optional<RemoteRTreeEvidence> commitDrivenBloom(String coordinator,String schema,String table,
            String index,IcebergHead head)throws IOException{
        commands.write(75);
        for(String part:List.of(coordinator,ProcessSecurityAuthority.USER,ProcessSecurityAuthority.TENANT,
                head.deployment().catalog(),schema,table,index,head.deployment().incarnation(),head.table().toString(),head.digest()))
            commands.writeUTF(part);
        commands.writeLong(head.deployment().revision());commands.writeLong(head.revision());commands.writeLong(head.snapshot());
        commands.flush();response();return RemoteRTreeEvidence.read(replies);
    }

    record OssHashIndex(String manifest, String selectedHead, RemoteRTreeEvidence publication) {}

    synchronized java.util.Optional<OssHashIndex> originalOssHash(String coordinator, String index, IcebergHead head)
            throws IOException {
        commands.write(89);
        for (String part : List.of(coordinator, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.TENANT,
                head.deployment().catalog(), "db", "docs", index, head.deployment().incarnation(),
                head.table().toString(), head.digest())) commands.writeUTF(part);
        commands.writeLong(head.deployment().revision());
        commands.writeLong(head.revision());
        commands.writeLong(head.snapshot());
        commands.flush();
        response();
        if (!replies.readBoolean()) return java.util.Optional.empty();
        var manifest = replies.readUTF();
        var digest = replies.readUTF();
        if (!manifest.matches("[0-9a-f]{64}") || !digest.equals(head.digest()))
            throw new IOException("Changed OSS hash publication");
        return java.util.Optional.of(new OssHashIndex(manifest, digest, RemoteRTreeEvidence.readPresent(replies)));
    }

    synchronized java.util.Optional<RemoteRTreeEvidence> remoteRTree(String coordinator, String index, IcebergHead head)
            throws IOException {
        commands.write(65);
        for (String part : List.of(coordinator, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.TENANT,
                head.deployment().catalog(), "db", "docs", index, head.deployment().incarnation(),
                head.table().toString(), head.digest())) commands.writeUTF(part);
        commands.writeLong(head.deployment().revision());
        commands.writeLong(head.revision());
        commands.writeLong(head.snapshot());
        commands.flush();
        response();
        return RemoteRTreeEvidence.read(replies);
    }

    synchronized IcebergHead iceberg(String coordinator, String catalog, String schema, String table)
            throws IOException {
        commands.write(26);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        var selected = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                catalog, replies.readUTF(), replies.readLong());
        var uuid = java.util.UUID.fromString(replies.readUTF());
        long snapshot = replies.readLong();
        long revision = replies.readLong();
        String digest = replies.readUTF();
        String root = replies.readUTF();
        String metadataUri = replies.readUTF();
        var metadata = icebergObject(java.net.URI.create(root));
        if (!metadata.uri().equals(metadataUri)) throw new IOException("Iceberg metadata location mismatch");
        int count = replies.readInt();
        if (count < 0 || count > 65536) throw new IOException("Invalid Iceberg roster size");
        var members = new java.util.ArrayList<ExactReceipt>(count);
        for (int i = 0; i < count; i++) members.add(icebergObject(java.net.URI.create(root)));
        return new IcebergHead(selected, uuid, snapshot, revision, digest, root, metadata, List.copyOf(members));
    }

    private ExactReceipt icebergObject(java.net.URI root) throws IOException {
        var revision = new ExactObjectRevision(StorageType.valueOf(replies.readUTF()), replies.readUTF(),
                replies.readUTF(), replies.readUTF(), replies.readLong());
        return new ExactReceipt(root.getScheme() + "://" + root.getRawAuthority() + "/" + revision.objectKey(),
                revision, replies.readUTF());
    }

    record NativeCompletion(int stage, int partition, byte[] attempt, byte[] report) {}

    synchronized java.util.List<NativeCompletion> generationReports(String coordinator, String job) throws IOException {
        commands.write(43);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(job);
        commands.flush();
        response();
        String expected = replies.readUTF();
        int count = replies.readInt();
        if (count <= 0 || count > 4096) throw new IOException("Invalid published export page count");
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        digest.update("PANGROVA-GENERATION-NATIVE-REPORTS-V1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        var cohort = new java.util.ArrayList<NativeCompletion>();
        for (int index = 0; index < count; index++) {
            var value = new NativeCompletion(replies.readInt(), replies.readInt(),
                    completionBytes(4096), completionBytes(48 * 1024));
            digest.update(org.pangrova.common.crypto.Sha256Digests.sha256().digest(value.report()));
            cohort.add(value);
        }
        if (!java.util.HexFormat.of().formatHex(digest.digest()).equals(expected)) {
            throw new IOException("Native report set differs from published generation");
        }
        return java.util.List.copyOf(cohort);
    }

    synchronized IndependentGeneratedAppend generatedAppend(String coordinator, String query, String catalog,
            String schema, String table, String target, int expectedRows) throws Exception {
        commands.write(64);
        for (String value : List.of(coordinator, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.TENANT,
                query, catalog, schema, table, target)) commands.writeUTF(value);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new AssertionError("Original generated INSERT has no authorized publication yet");
        return IndependentGeneratedAppend.read(replies, objects, frameScope, query, target, expectedRows);
    }

    private byte[] completionBytes(int limit) throws IOException {
        int length = replies.readInt();
        if (length <= 0 || length > limit) throw new IOException("Invalid generation receipt length");
        byte[] bytes = new byte[length];
        replies.readFully(bytes);
        return bytes;
    }

    synchronized java.util.Optional<MetaExternalReadFixture> originalRegistration(String coordinator,
            String catalog, String schema, String table) throws IOException {
        commands.write(25);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        int bytes = replies.readInt();
        if (bytes == 0) return java.util.Optional.empty();
        if (bytes < 0 || bytes > 8 * 1024 * 1024) throw new IOException("Invalid external evidence size");
        return java.util.Optional.of(MetaExternalReadFixture.receive(replies, bytes));
    }

    record OriginalLanceHead(java.util.UUID table, long version, long rows, long revision,
            SourceCatalogDeployment deployment, String physical, String uri, String blobFingerprint, long authorizationRevision) {}

    record LanceHead(java.util.UUID table, long generation, long revision, long version, long rows,
            String schemaSha256, String physicalId, String uri, String storageScope, String payloadSha256,
            java.util.Optional<String> parentFingerprint, java.util.Optional<ExactReceipt> parentManifest,
            java.util.Optional<String> blobFingerprint, java.util.Optional<ExactReceipt> blobManifest) {}

    synchronized LanceHead lanceHead(String coordinator, String catalog, String schema, String table) throws IOException {
        commands.write(92);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        var tableId = java.util.UUID.fromString(replies.readUTF());
        long generation = replies.readLong(), revision = replies.readLong(), version = replies.readLong(),
                rows = replies.readLong();
        String schemaSha = replies.readUTF(), physical = replies.readUTF(), uri = replies.readUTF(),
                scope = replies.readUTF(), payload = replies.readUTF();
        if (generation < 0 || revision <= 0 || version < 0 || rows < 0
                || version == 0 && rows != 0 || !schemaSha.matches("[0-9a-f]{64}")) {
            throw new IOException("Invalid original Lance declaration head");
        }
        var parentFingerprint = replies.readBoolean()
                ? java.util.Optional.of(replies.readUTF()) : java.util.Optional.<String>empty();
        var parentManifest = parentFingerprint.isPresent()
                ? java.util.Optional.of(exact(org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri), scope))
                : java.util.Optional.<ExactReceipt>empty();
        var blobFingerprint = java.util.Optional.<String>empty();
        var blobManifest = java.util.Optional.<ExactReceipt>empty();
        if (replies.readBoolean()) {
            String execution = replies.readUTF();
            blobFingerprint = java.util.Optional.of(replies.readUTF());
            blobManifest = java.util.Optional.of(exact(org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri), scope));
            replies.readUTF();
            replies.readUTF();
            replies.readLong();
            replies.readLong();
            replies.readInt();
            replies.readUTF();
            replies.readUTF();
        }
        return new LanceHead(tableId, generation, revision, version, rows, schemaSha, physical, uri, scope, payload,
                parentFingerprint, parentManifest, blobFingerprint, blobManifest);
    }

    synchronized OriginalLanceHead originalLanceHead(String coordinator, String catalog, String schema, String table)
            throws IOException {
        commands.write(71);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        var head = new OriginalLanceHead(java.util.UUID.fromString(replies.readUTF()), replies.readLong(), replies.readLong(), replies.readLong(),
                new SourceCatalogDeployment(catalog,replies.readUTF(),replies.readLong()),replies.readUTF(),replies.readUTF(),replies.readUTF(),replies.readLong());
        if (head.version() < 0 || head.rows() < 0 || head.revision() <= 0
                || head.version() == 0 && head.rows() != 0) throw new IOException("Invalid original Lance head");
        return head;
    }

    synchronized long installProtectedLance(String coordinator,String catalog,boolean mask,long version,String fingerprint,
            String manifestSha256,Map<String,Integer> fields)throws IOException {
        commands.write(74);commands.writeUTF(coordinator);commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);commands.writeUTF(catalog);commands.writeUTF("default");commands.writeUTF("records");
        commands.writeBoolean(mask);commands.writeLong(version);commands.writeUTF(fingerprint);commands.writeUTF(manifestSha256);
        if(fields.isEmpty() || fields.size()>256)throw new IOException("Expected exact SDK fields");
        commands.writeShort(fields.size());
        for(var field:fields.entrySet().stream().sorted(Map.Entry.comparingByValue()).toList()){commands.writeInt(field.getValue());commands.writeUTF(field.getKey());}
        commands.flush();response();
        var revision=replies.readLong();if(revision<=0)throw new IOException("Missing original policy receipt");return revision;
    }

    synchronized OriginalLance lance(String coordinator, String catalog, String schema, String table) throws IOException {
        commands.write(23);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.flush();
        response();
        return originalLanceReply(catalog);
    }

    synchronized OriginalLance heldLance(String coordinator, String dataset, long version, String source)
            throws IOException {
        var names = dataset.split("[.]", -1);
        var target = source.split("[.]", -1);
        if (names.length != 3 || target.length != 3 || version < 1) throw new IOException("Expected a Dataset key");
        commands.write(73);
        commands.writeUTF(coordinator); commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        for (var component : names) commands.writeUTF(component);
        commands.writeLong(version);
        for (var component : target) commands.writeUTF(component);
        commands.flush(); response();
        return originalLanceReply(target[0]);
    }

    private OriginalLance originalLanceReply(String catalog) throws IOException {
        var stable = java.util.UUID.fromString(replies.readUTF());
        var physical = replies.readUTF();
        var deployment = new SourceCatalogDeployment(catalog, replies.readUTF(), replies.readLong());
        var version = replies.readLong();
        var uri = replies.readUTF();
        var scope = replies.readUTF();
        var generation = replies.readLong();
        var rows = replies.readLong();
        var hex = java.util.HexFormat.of();
        var fingerprint = hex.parseHex(replies.readUTF());
        var membership = replies.readUTF();
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri);
        var manifest = exact(provider, scope);
        var relative = "_pangrova/prepared/" + membership + ".manifest";
        if (!manifest.uri().equals(uri + "/" + relative)) throw new IOException("Foreign manifest");
        var accepted = new AcceptedSourceSnapshot(deployment, ProcessSecurityAuthority.TENANT, physical,
                generation, uri, version, relative, hex.parseHex(manifest.sha256()), fingerprint,
                manifest.revision().sizeBytes(), "V2", membership, deployment.revision(), scope);
        int count = replies.readInt();
        if (count < 0 || count > 256 || count == 0 && rows != 0) throw new IOException("Invalid Lance roster size");
        var files = new java.util.ArrayList<ExactReceipt>(count);
        for (int i = 0; i < count; i++) {
            var file = exact(provider, scope);
            if (!file.uri().startsWith(uri + "/data/")) throw new IOException("Foreign data file");
            files.add(file);
        }
        return new OriginalLance(stable, accepted, rows, manifest, List.copyOf(files));
    }

    private ExactReceipt exact(StorageType provider, String scope) throws IOException {
        var uri = replies.readUTF();
        var revision = new ExactObjectRevision(provider, scope, replies.readUTF(), replies.readUTF(), replies.readLong());
        return new ExactReceipt(uri, revision, replies.readUTF());
    }

    synchronized byte[] maintenance(String coordinator, java.util.UUID key, boolean summary) throws IOException {
        commands.write(24);
        commands.writeUTF(coordinator);
        commands.writeUTF(key.toString());
        commands.writeBoolean(summary);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new IOException("Maintenance record missing");
        int length = replies.readInt();
        if (length < 1 || length > 2 * 1024 * 1024) throw new IOException("Invalid maintenance record size");
        var value = new byte[length];
        replies.readFully(value);
        return value;
    }

    record Destination(java.util.UUID tableId, String formatTableUuid,
                       String catalogIncarnationId, long catalogRevision, long version) {}

    synchronized Destination destination(String coordinator, String catalog, String table) throws IOException {
        commands.write(22);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF("default");
        commands.writeUTF(table);
        commands.flush();
        response();
        return new Destination(java.util.UUID.fromString(replies.readUTF()), replies.readUTF(), replies.readUTF(),
                replies.readLong(), replies.readLong());
    }

    record Shuffle(long currentFence, java.util.UUID event,
            org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence evidence) {}

    synchronized Shuffle shuffle(String coordinator, String id) throws IOException {
        commands.write(32);
        commands.writeUTF(coordinator);
        commands.writeUTF(id);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new IOException("Missing current shuffle owner");
        long fence = replies.readLong();
        var event = java.util.UUID.fromString(replies.readUTF());
        var evidence = org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence.parseDelimitedFrom(replies);
        if (evidence == null || fence <= 0) throw new IOException("Missing shuffle evidence");
        return new Shuffle(fence, event, evidence);
    }

    @FunctionalInterface
    interface HeldStageCheck {
        void verify(org.pangrova.server.coordinator.bootstrap.MetaPublishedStageMember member) throws Exception;
    }

    /** Busy is reported only from a live parent read. A refused or uncertain proof is an error. */
    synchronized boolean withPublishedStage(String coordinator, java.util.UUID id, String manifest,
            org.pangrova.filesystem.api.object.ObjectLocation location, HeldStageCheck check) throws Exception {
        commands.write(62); commands.writeUTF(coordinator); commands.writeUTF(id.toString());
        commands.writeUTF(ProcessSecurityAuthority.TENANT); commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.flush();
        if (!replies.readBoolean()) return false;
        try {
            var member = org.pangrova.server.coordinator.bootstrap.MetaPublishedStageMember.read(replies, id, manifest,
                    ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER, location);
            check.verify(member);
        } finally {
            commands.writeBoolean(true); commands.flush();
            if (!replies.readBoolean()) throw new IOException("Original Stage observer did not yield");
        }
        return true;
    }

    record OriginalWriteReceipt(String executionId, String fingerprint,
            org.pangrova.persistence.query.api.enums.WriteCommitState state,
            org.pangrova.protocol.meta.v1.SourceIntentKind sourceKind, java.util.UUID table,
            long expectedHead, long committedHead) {}

    record AcceptedBlob(String execution, String fingerprint, long version, long rows, int fieldId, String datasetUri,
                        boolean currentHead, ExactReceipt manifest) {}

    synchronized AcceptedBlob acceptedBlob(String coordinator, String catalog, String schema, String table,
            long version, String execution, String fingerprint) throws IOException {
        return originalBlobStage(coordinator,catalog,schema,table,version,execution,fingerprint).acceptance();
    }

    record OriginalBlobStage(AcceptedBlob acceptance,String stageRequest,String retirement,String candidateObservation) {}
    synchronized OriginalBlobStage originalBlobStage(String coordinator,String catalog,String schema,String table,
            long version,String execution,String fingerprint) throws IOException {
        commands.write(63);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(table);
        commands.writeLong(version);
        commands.writeUTF(execution);
        commands.writeUTF(fingerprint);
        commands.flush();
        response();
        var owner = replies.readUTF();
        var membership = replies.readUTF();
        long selected = replies.readLong();
        long rows = replies.readLong();
        int fieldId = replies.readInt();
        var uri = replies.readUTF();
        var scope = replies.readUTF();
        boolean current = replies.readBoolean();
        var manifest = exact(org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri), scope);
        if (!owner.equals(execution) || !membership.equals(fingerprint) || selected != version || selected <= 0
                || rows <= 0 || fieldId < 0 || manifest.revision().sizeBytes() <= 0
                || !manifest.uri().equals(uri + "/_pangrova/prepared/" + fingerprint + ".manifest")) {
            throw new IOException("Invalid exact original Blob receipt");
        }
        var request=replies.readUTF();var retirement=replies.readUTF();var observation=replies.readUTF();
        if (!java.util.stream.Stream.of(request,retirement,observation).allMatch(org.pangrova.common.crypto.Sha256Digests::isSha256Hex))
            throw new IOException("Invalid original Stage receipt");
        return new OriginalBlobStage(new AcceptedBlob(owner, membership, selected, rows, fieldId, uri, current, manifest),
                request,retirement,observation);
    }

    record BlobAuditedVersion(long version,long rows,long verifiedMedia) {}
    record BlobFlightSlot(String read,int phase,boolean retired,long opened,String task,String attempt,String worker,String checksum,boolean released){}
    synchronized java.util.Optional<BlobFlightSlot> blobFlightSlot(String coordinator,org.pangrova.common.client.dataset.DatasetVersionId id,String catalog,
            String schema,String table,String fingerprint,String original)throws IOException{
        if(original.isBlank()||!fingerprint.matches("[0-9a-f]{64}"))throw new IOException("Missing original Dataset read");
        commands.write(90);commands.writeUTF(coordinator);commands.writeUTF(ProcessSecurityAuthority.TENANT);commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(id.catalog());commands.writeUTF(id.schema());commands.writeUTF(id.name());commands.writeLong(id.version());
        commands.writeUTF(catalog);commands.writeUTF(schema);commands.writeUTF(table);commands.writeUTF(fingerprint);commands.writeUTF(original);commands.flush();
        if(!replies.readBoolean())return java.util.Optional.empty();
        var slot=new BlobFlightSlot(replies.readUTF(),replies.readUnsignedByte(),replies.readBoolean(),replies.readLong(),replies.readUTF(),
                replies.readUTF(),replies.readUTF(),replies.readUTF(),replies.readBoolean());
        if(!slot.read().equals(original)||slot.phase()>3||slot.retired()!=(slot.phase()==3)||slot.opened()<=0||slot.task().isBlank()
                ||!slot.attempt().matches("[0-9a-f]{32}")||!slot.worker().matches("[0-9a-f]{64}")||!slot.checksum().matches("[0-9a-f]{64}")
                ||slot.retired()&&!slot.released())throw new IOException("Changed original physical Flight attempt");
        return java.util.Optional.of(slot);
    }
    record BlobDatasetRead(String read,int phase,boolean drained) {}
    synchronized java.util.Optional<BlobDatasetRead> blobDatasetRead(String coordinator,
            org.pangrova.common.client.dataset.DatasetVersionId id,String catalog,String schema,String table,String fingerprint,String original)throws IOException {
        if(!fingerprint.matches("[0-9a-f]{64}"))throw new IOException("Invalid original Blob source");
        commands.write(84);commands.writeUTF(coordinator);commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(id.catalog());commands.writeUTF(id.schema());commands.writeUTF(id.name());commands.writeLong(id.version());
        commands.writeUTF(catalog);commands.writeUTF(schema);commands.writeUTF(table);commands.writeUTF(fingerprint);commands.writeUTF(original);commands.flush();
        if(!replies.readBoolean())return java.util.Optional.empty();
        String read=replies.readUTF();int phase=replies.readUnsignedByte();boolean drained=replies.readBoolean();
        if(read.isBlank()||!original.isEmpty()&&!read.equals(original)||phase>3||drained!=(phase==3))throw new IOException("Changed original Dataset read");
        return java.util.Optional.of(new BlobDatasetRead(read,phase,drained));
    }

    record OriginalReleasedInput(long acquired,long retired,long terminalMillis) {}
    record BlobVersionAudit(long head,long retainedMediaPins,List<BlobAuditedVersion> versions,java.util.Optional<OriginalReleasedInput> release) {}
    synchronized BlobVersionAudit blobVersionAudit(String coordinator, String schema, String table, OriginalLanceHead source)
            throws IOException {
        return blobVersionAudit(coordinator,schema,table,source,0,"",0);
    }
    synchronized BlobVersionAudit blobVersionAudit(String coordinator, String schema, String table, OriginalLanceHead source,
            long parent,String execution,long originalAclRevision) throws IOException {
        if (source.version()<1 || source.version()>64 || !source.blobFingerprint().matches("[0-9a-f]{64}")) {
            throw new IOException("Expected the original accepted native Blob head");
        }
        commands.write(78); commands.writeUTF(coordinator); commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT); commands.writeUTF(source.deployment().catalog());
        commands.writeUTF(schema); commands.writeUTF(table); commands.writeUTF(source.deployment().incarnation());
        commands.writeLong(source.deployment().revision()); commands.writeUTF(source.table().toString()); commands.writeUTF(source.physical());
        commands.writeUTF(source.uri()); commands.writeLong(source.version()); commands.writeUTF(source.blobFingerprint());
        commands.writeBoolean(!execution.isEmpty());
        if(!execution.isEmpty()){commands.writeLong(parent);commands.writeUTF(execution);commands.writeLong(originalAclRevision);}
        commands.flush(); response();
        long version=replies.readLong(), pins=replies.readLong(); int count=replies.readInt();
        if (version!=source.version() || count!=version || pins<0) throw new IOException("Incomplete original Blob version audit");
        var items=new java.util.ArrayList<BlobAuditedVersion>();
        for(int i=0;i<count;i++){
            var item=new BlobAuditedVersion(replies.readLong(),replies.readLong(),replies.readLong());
            if(item.version()!=i+1L || item.rows()<0 || item.verifiedMedia()<0) throw new IOException("Invalid exact version counts");
            items.add(item);
        }
        boolean hasRelease=replies.readBoolean();
        if(hasRelease==execution.isEmpty()) throw new IOException("Original release selection changed");
        var release=hasRelease?java.util.Optional.of(new OriginalReleasedInput(replies.readLong(),replies.readLong(),replies.readLong()))
                :java.util.Optional.<OriginalReleasedInput>empty();
        if(release.filter(r->r.acquired()<=0 || r.acquired()>=r.retired() || r.terminalMillis()<=0).isPresent())
            throw new IOException("Invalid original retirement");
        return new BlobVersionAudit(version,pins,List.copyOf(items),release);
    }

    record BlobCustodyCounts(long declaredRevision, long allocated, long accepted) {}

    synchronized BlobCustodyCounts blobCustodyCounts(String coordinator, SourceCatalogDeployment deployment,
            String schema, String table, java.util.UUID uuid, String physical, String datasetUri) throws IOException {
        commands.write(77); commands.writeUTF(coordinator); commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT); commands.writeUTF(deployment.catalog());
        commands.writeUTF(schema); commands.writeUTF(table); commands.writeUTF(deployment.incarnation());
        commands.writeLong(deployment.revision()); commands.writeUTF(uuid.toString()); commands.writeUTF(physical);
        commands.writeUTF(datasetUri); commands.flush(); response();
        var value=new BlobCustodyCounts(replies.readLong(),replies.readLong(),replies.readLong());
        if (value.declaredRevision()<=0 || value.accepted()<0 || value.allocated()<value.accepted()) {
            throw new IOException("Invalid original Blob custody coverage");
        }
        return value;
    }

    record RetainedBlob(AcceptedBlob acceptance, ExactReceipt pack, java.time.Instant acceptedAt,
            long revision, String parentFingerprint, String parentPack, String indexSha256, int indexBytes,java.util.OptionalLong liveRevision) {}

    synchronized RetainedBlob retainedBlob(String coordinator, String catalog, String schema, String table,
            long version) throws IOException {
        commands.write(67); commands.writeUTF(coordinator); commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT); commands.writeUTF(catalog); commands.writeUTF(schema);
        commands.writeUTF(table); commands.writeLong(version); commands.flush(); response();
        var id = replies.readUTF(); var fp = replies.readUTF(); var selected = replies.readLong();
        var rows = replies.readLong(); int field = replies.readInt(); var uri = replies.readUTF();
        var scope = replies.readUTF(); boolean current = replies.readBoolean();
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri);
        var manifest = exact(provider, scope); var pack = exact(provider, scope);
        var time = java.time.Instant.parse(replies.readUTF()); long revision = replies.readLong();
        var parent = replies.readUTF(); var parentPack = replies.readUTF(); var index = replies.readUTF();
        long bytes = replies.readLong();
        var live=replies.readBoolean()?java.util.OptionalLong.of(replies.readLong()):java.util.OptionalLong.empty();
        if(live.isPresent() && live.getAsLong()!=revision)throw new IOException("Invalid positive custody");
        if (selected != version || version <= 0 || rows <= 0 || field < 0 || id.isBlank() || revision <= 0
                || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(fp)
                || (selected == 1) != parent.isEmpty() || parent.isEmpty() != parentPack.isEmpty()
                || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(index)
                || bytes <= 0 || bytes > 64 * 1024 || bytes >= pack.revision().sizeBytes()
                || pack.revision().sizeBytes() > 1024 * 1024 || !pack.uri().equals(uri
                        + "/_pangrova/blob-extents/" + fp + "/" + pack.sha256() + ".bin")
                || !manifest.uri().equals(uri + "/_pangrova/prepared/" + fp + ".manifest")) {
            throw new IOException("Foreign or incomplete retained Blob history");
        }
        return new RetainedBlob(new AcceptedBlob(id, fp, selected, rows, field, uri, current, manifest), pack,
                time, revision, parent, parentPack, index, Math.toIntExact(bytes),live);
    }

    synchronized java.util.Optional<OriginalWriteReceipt> originalWriteReceipt(String coordinator, String id)
            throws IOException {
        return historicalWrite(coordinator, id).map(OriginalBlobAdmissionEvidence::receipt);
    }

    synchronized OriginalBlobAdmissionEvidence committed(String coordinator, String id) throws IOException {
        return historicalWrite(coordinator, id).orElseThrow(() -> new IOException("No original write for query " + id));
    }

    private java.util.Optional<OriginalBlobAdmissionEvidence> historicalWrite(String coordinator, String id)
            throws IOException {
        commands.write(33);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(id);
        commands.writeBoolean(false);
        commands.flush();
        response();
        if (!replies.readBoolean()) {
            var reason = replies.readUTF();
            if (reason.equals("QUERY_JOURNAL_RETAINED_ABSENT")) return java.util.Optional.empty();
            throw new IOException("Write admission unavailable: " + reason);
        }
        OriginalBlobAdmissionEvidence original = null;
        try (var trust = objects.trustSdkInIsolatedJvm()) {
            original = OriginalBlobAdmissionEvidence.receive(queryJournal, id, replies);
        } finally {
            commands.writeBoolean(original != null);
            commands.flush();
        }
        response();
        if (!replies.readBoolean()) throw new IOException("Write custody expired");
        return java.util.Optional.of(original);
    }

    record Admission(String queryId, String coordinator, String incarnation, long fence, java.util.UUID event,
                     long timestamp, String keyDigest, String requestDigest, boolean explicitKey) {}
    record History(Admission admission, java.util.Optional<Boolean> retired, String state, long completed) {}

    record OriginalWriteProgress(String query,
            org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase phase, String fingerprint,
            java.util.Optional<Boolean> retired, String terminalState, long observedRevision) {}

    synchronized OriginalWriteProgress originalWriteProgress(String coordinator, String id) throws IOException {
        commands.write(68);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(id);
        commands.writeBoolean(false);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new IOException("Original write progress unavailable: " + replies.readUTF());
        String query = replies.readUTF();
        var phase = org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.forNumber(replies.readInt());
        String fingerprint = replies.readUTF();
        var retired = switch (replies.readByte()) {
            case -1 -> java.util.Optional.<Boolean>empty();
            case 0 -> java.util.Optional.of(false);
            case 1 -> java.util.Optional.of(true);
            default -> throw new IOException("Invalid original retirement");
        };
        String terminal = replies.readUTF();
        long revision = replies.readLong();
        if (!query.equals(id) || phase == null || revision <= 0 || retired.isEmpty()
                || phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.PHASE_UNSPECIFIED
                || (phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.NO_MANAGED_INTENT
                        ? !fingerprint.isEmpty() : !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(fingerprint))) {
            throw new IOException("Changed original write progress");
        }
        return new OriginalWriteProgress(query, phase, fingerprint, retired, terminal, revision);
    }

    synchronized History history(String coordinator, String id, boolean audit) throws IOException {
        commands.write(30);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(id);
        commands.writeBoolean(audit);
        commands.flush();
        response();
        if (!replies.readBoolean()) throw new IOException("Query history unavailable: " + replies.readUTF());
        var admission = new Admission(replies.readUTF(), replies.readUTF(), replies.readUTF(), replies.readLong(),
                java.util.UUID.fromString(replies.readUTF()), replies.readLong(), replies.readUTF(), replies.readUTF(),
                replies.readBoolean());
        var retirement = switch (replies.readByte()) {
            case -1 -> java.util.Optional.<Boolean>empty();
            case 0 -> java.util.Optional.of(false);
            case 1 -> java.util.Optional.of(true);
            default -> throw new IOException("Invalid retirement observation");
        };
        var history = new History(admission, retirement, replies.readUTF(), replies.readLong());
        if (!id.equals(admission.queryId()) || admission.fence() <= 0 || (!audit && retirement.isEmpty())) {
            throw new IOException("Incomplete query identity or owner observation");
        }
        return history;
    }

    synchronized List<org.pangrova.security.api.audit.AuditEvent> events(String coordinator, String id)
            throws IOException {
        commands.write(31);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.flush();
        response();
        int count = replies.readInt();
        if (count < 0 || count > 256) throw new IOException("Unexpected event count");
        var events = new java.util.ArrayList<org.pangrova.security.api.audit.AuditEvent>();
        while (count-- > 0) {
            String event = replies.readUTF();
            String type = replies.readUTF();
            long timestamp = replies.readLong();
            int length = replies.readInt();
            if (length <= 0 || length > 48 * 1024) throw new IOException("Unexpected event size");
            byte[] body = new byte[length];
            replies.readFully(body);
            var decoded = JsonMapperFactory.shared().readValue(body, org.pangrova.security.api.audit.AuditEvent.class);
            if (!decoded.eventId().equals(event) || !decoded.eventType().name().equals(type)
                    || decoded.timestamp().toEpochMilli() != timestamp
                    || !ProcessSecurityAuthority.USER.equals(decoded.principal())) {
                throw new IOException("Audit payload differs from authority");
            }
            if (id.equals(decoded.queryId())) events.add(decoded);
        }
        events.sort(java.util.Comparator.comparing(org.pangrova.security.api.audit.AuditEvent::timestamp)
                .thenComparing(org.pangrova.security.api.audit.AuditEvent::eventId));
        return List.copyOf(events);
    }

    synchronized int active(String coordinator) {
        try {
            commands.write(3);
            commands.writeUTF(coordinator);
            commands.writeUTF(ProcessSecurityAuthority.ADMIN);
            commands.writeUTF(ProcessSecurityAuthority.TENANT);
            commands.flush();
            response();
            int slots = replies.readInt();
            if (slots < 0) throw new IOException("Invalid tenant slot count");
            return slots;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @FunctionalInterface
    interface Launch {
        Process start(String settings) throws IOException;
    }

    synchronized Process start(Role role, String name, Path ledger, TestTlsAuthority.Identity application,
            Launch launch) throws IOException {
        boolean worker = role == Role.WORKER;
        if (NATIVE_OBSERVER.equals(name) && (nativeRelease == null || role != Role.QUERY || nativeObserver != null)) {
            throw new IOException("Native observer must be independently enrolled exactly once");
        }
        var previous = latest(ledger);
        // A crashed Shuffle host may reopen its retained query but must never replace the
        // native writer or acquire an operator grant through ordinary process enrollment.
        boolean retainedReader = nativeRelease != null && shuffle.isPresent() && nativeStep == 4
                && NATIVE_WRITER.equals(name) && role == Role.QUERY && nativeWriter != null;
        if (retainedReader && nativeWriter.isAlive()) {
            throw new IOException("Original Shuffle writer is still running");
        }
        commands.write(retainedReader ? 97 : 1);
        commands.writeUTF(name);
        commands.writeUTF(role.name());
        if (requiresApplicationIdentity()) {
            // Private local fixture pipe only. The child uses the files of this exact application launch.
            commands.writeUTF(application.certificateChain().toRealPath().toString());
            commands.writeUTF(application.privateKey().toRealPath().toString());
        }
        commands.flush();
        response();
        var config = new HashMap<String, String>();
        int size = replies.readInt();
        if (size < 1 || size > 64) throw new IOException("Invalid Meta settings count");
        for (int i = 0; i < size; i++) {
            String key = replies.readUTF();
            if (!key.startsWith("meta.client.") || config.put(key, replies.readUTF()) != null) {
                throw new IOException("Invalid Meta deployment setting");
            }
        }
        var deployment = PangrovaConfiguration.fromYaml(config);
        String leaf;
        MetaDeploymentSettings bound;
        if (worker) {
            var selected = MetaDeploymentSettings.selectWorker(deployment).orElseThrow();
            leaf = selected.leafSha256();
            bound = selected.deployment();
        } else {
            var selected = MetaDeploymentSettings.selectCoordinator(deployment).orElseThrow();
            if (selected.catalogConfigProvider().isPresent() != (role == Role.QUERY)
                    || selected.semanticDefinitionProvider().isPresent()
                    || selected.qualityResultProvider().isPresent() != (role == Role.COMBINED)) {
                throw new IOException("Unexpected Meta provider assignment for " + role);
            }
            leaf = selected.leafSha256();
            bound = selected.deployment();
            config.putAll(routes);
            boolean observer = name.equals(NATIVE_OBSERVER);
            if (observer && (nativeRelease == null || role != Role.QUERY)) {
                throw new IOException("Unqualified Native observer role");
            }
            config.putAll(role == Role.QUERY && !observer ? catalogWrites : catalogReads);
        }
        if (requiresApplicationIdentity() && (!Files.isSameFile(bound.certificateChain(), application.certificateChain())
                || !Files.isSameFile(bound.privateKey(), application.privateKey()))) {
            throw new IOException("Fleet enrollment replaced this process's application identity");
        }
        var ready = Path.of(config.get("meta.client." + (worker ? "worker" : "coordinator")
                + ".enrollment-ready-directory"));
        var settings = new StringBuilder("\n");
        for (var setting : config.entrySet()) {
            settings.append(setting.getKey()).append(": ")
                    .append(JsonMapperFactory.shared().writeValueAsString(setting.getValue())).append('\n');
        }
        Process child = launch.start(settings.toString());
        try {
            var identity = await("original process identity").atMost(Duration.ofSeconds(45)).until(() -> {
                if (!child.isAlive()) throw new IOException(name + " exited before enrollment");
                return latest(ledger);
            }, id -> id != null && !id.equals(previous));
            if (worker) {
                WorkerProcessIdentity.newBuilder().setWorkerId(name).setAdmissionDomainId(identity.ownershipDomainId())
                        .setIncarnationId(identity.incarnationId()).build().writeDelimitedTo(commands);
            } else {
                CoordinatorProcessIdentity.newBuilder().setCoordinatorId(name)
                        .setIncarnation(identity.incarnationId()).build().writeDelimitedTo(commands);
            }
            commands.flush();
            response();
            if (!replies.readBoolean()) throw new IOException("Enrollment denied");
            Files.createFile(ready.resolve(identity.ownershipDomainId() + "." + identity.incarnationId() + "."
                    + leaf + ".ready"), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            if (nativeRelease != null && NATIVE_WRITER.equals(name) && !retainedReader) nativeWriter = child;
            if (NATIVE_OBSERVER.equals(name)) nativeObserver = child;
            return child;
        } catch (RuntimeException | IOException | Error failed) {
            child.destroyForcibly();
            throw failed;
        }
    }

    private static ProcessIncarnationStore.Identity latest(Path directory) throws IOException {
        try {
            return ProcessIncarnationStore.readPublishedIdentity(directory);
        } catch (NoSuchFileException unpublished) {
            return null;
        }
    }

    @Override public void close() throws Exception {
        try (var storage = ownsObjects ? objects : null; replies) {
            commands.close();
            try {
                if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
                    throw new IOException("Meta authority shutdown failed. See " + work.resolve("authority.log"));
                }
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
        }
    }

    record DerivedRead(String state, String subject, long revision, long generation, long fence,
            long witnessRevision, long witnessGeneration, boolean anchorLive) {}

    record DerivedRecipe(String parameters, String model, String recipe, String generation) {}

    private void derivedSelector(String coordinator, int kind) throws IOException {
        commands.write(66);
        commands.writeUTF(coordinator);
        commands.writeByte(kind);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        commands.writeUTF(ProcessSecurityAuthority.USER);
    }

    private void derivedResponse() throws IOException {
        commands.flush();
        response();
        int code = replies.readUnsignedByte();
        if (code == 0) throw new IOException("Original derived Dataset selection absent");
        if (code != 1) throw new IOException("Original derived Dataset evidence unavailable or denied");
    }

    synchronized DerivedRead derivedRead(String coordinator, String read) throws IOException {
        derivedSelector(coordinator, 1);
        commands.writeUTF(read);
        derivedResponse();
        var state = switch (replies.readUnsignedByte()) {
            case 0 -> "PREPARING";
            case 1 -> "ACTIVE";
            case 2 -> "CLOSING";
            case 3 -> "DRAINED";
            default -> throw new IOException("Invalid lease state");
        };
        return new DerivedRead(state, replies.readUTF(), replies.readLong(), replies.readLong(), replies.readLong(),
                replies.readLong(), replies.readLong(), replies.readBoolean());
    }

    synchronized DerivedRecipe derivedRecipe(String coordinator, String catalog, String schema,
            String dataset, long version, String manifest, String root) throws IOException {
        derivedSelector(coordinator, 2);
        commands.writeUTF(catalog);
        commands.writeUTF(schema);
        commands.writeUTF(dataset);
        commands.writeLong(version);
        commands.writeUTF(manifest);
        commands.writeUTF(root);
        derivedResponse();
        return new DerivedRecipe(replies.readUTF(), replies.readUTF(), replies.readUTF(), replies.readUTF());
    }

    record DatasetPin(String owner, java.util.UUID table, long snapshot, java.util.UUID reference,
            String fingerprint) {}

    record DatasetEvidence(int stage, String phase, String identity, int reads, boolean drained,
            java.util.Optional<DatasetPin> paimon) {
        boolean retired() { return stage == 6; }
        boolean held() { return !retired() && phase.equals("PINNED"); }
    }

    synchronized org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header datasetPhysicalHeader(
            String coordinator, String dataset, long version, String source, String logicalManifest) throws IOException {
        var name = dataset.split("[.]", -1);
        var target = source.split("[.]", -1);
        if (name.length != 3 || target.length != 3 || version < 1 || !logicalManifest.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Expected an exact Dataset publication");
        }
        var key = new org.pangrova.metastore.client.TrainingDatasetClient.Key(
                ProcessSecurityAuthority.TENANT, name[0], name[1], name[2], version);
        commands.write(70);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(key.tenant());
        for (var component : name) commands.writeUTF(component);
        commands.writeLong(version);
        for (var component : target) commands.writeUTF(component);
        commands.flush();
        response();
        long revision = replies.readLong(), acl = replies.readLong();
        int length = replies.readInt();
        if (revision < 1 || acl < 1 || length < 1 || length > 56 * 1024) {
            throw new IOException("Invalid retained physical Dataset observation");
        }
        byte[] bytes = new byte[length];
        replies.readFully(bytes);
        var row = org.pangrova.metastore.client.TrainingDatasetClient.decodeExactRow(
                com.google.protobuf.ByteString.copyFrom(bytes));
        return org.pangrova.server.coordinator.bootstrap.DatasetPhysicalQualificationObservation.sealedHeader(
                row, key, ProcessSecurityAuthority.USER, source, logicalManifest)
                .orElseThrow(() -> new IOException("Original physical Dataset has no sealed roster"));
    }

    synchronized DatasetEvidence dataset(String coordinator, String dataset, long version, String source,
            String readId) throws IOException {
        var name = dataset.split("[.]", -1);
        var target = source.split("[.]", -1);
        if (name.length != 3 || target.length != 3 || version <= 0) throw new IllegalArgumentException("Dataset key");
        commands.write(44);
        commands.writeUTF(coordinator);
        commands.writeUTF(ProcessSecurityAuthority.USER);
        commands.writeUTF(ProcessSecurityAuthority.TENANT);
        for (var component : name) commands.writeUTF(component);
        commands.writeLong(version);
        for (var component : target) commands.writeUTF(component);
        commands.writeUTF(readId);
        commands.flush();
        response();
        int stage = replies.readInt();
        String phase = replies.readUTF();
        String identity = replies.readUTF();
        int reads = replies.readInt();
        boolean drained = replies.readBoolean();
        var pin = replies.readBoolean() ? java.util.Optional.of(new DatasetPin(replies.readUTF(),
                java.util.UUID.fromString(replies.readUTF()), replies.readLong(),
                java.util.UUID.fromString(replies.readUTF()), replies.readUTF())) : java.util.Optional.<DatasetPin>empty();
        return new DatasetEvidence(stage, phase, identity, reads, drained, pin);
    }
}
