package org.pangrova.metastore.client;

import org.pangrova.metastore.client.codec.MetaWireCodec;

import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.LiveFileAuthority.Grant;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Signed directory and individually enrolled process identities for a single isolated process suite. */
public final class LiveProcessAuthority implements LiveQueryHostScenario.CatalogSeed {
    private final DataInputStream requests = new DataInputStream(System.in);
    private final DataOutputStream replies = new DataOutputStream(System.out);
    private final Map<String, MetaClientConfig> coordinators = new HashMap<>();
    private final Map<String, WorkerProcessIdentity> workers = new HashMap<>();
    private final Map<String, CoordinatorProcessIdentity> coordinatorIds = new HashMap<>();
    private Optional<LiveFirstCatalogInstallation> firstCatalog = Optional.empty();
    private MetaRoute workerRegistry;
    private MetaRoute coordinatorRegistry;
    private final Optional<Path> applicationRoot;
    private final Optional<byte[]> nativeRelease;
    private static final String NATIVE_WRITER = "local-process-coordinator";
    private static final String NATIVE_OBSERVER = "native-observer-process-coordinator";
    private NativeIssuer nativeIssuer;
    private java.util.concurrent.Callable<CoordinatorMembershipSession> replacementReader;
    private Participant registeredWriter;
    private boolean enrollingRetainedReader;
    private Role writerRole;
    private Runnable revokeNativeWriter;
    private boolean writerRetired;
    private CoordinatorMembershipSession nativeReader;
    private int nativeStep;
    private NativeParticipants nativeParticipants;

    private record Participant(CoordinatorProcessIdentity process, long enrollment, com.google.protobuf.ByteString leaf) {
        static Participant of(CurrentCoordinatorEnrollment actor) {
            return new Participant(actor.getIdentity(), actor.getEnrollmentRevision(), actor.getCertificateSha256());
        }
    }

    private record NativeParticipants(Participant writer, Participant observer) {}
    private final java.util.Set<java.security.PublicKey> processKeys = new java.util.HashSet<>();
    private MetaRoute source;
    private MetaRoute execution;
    private final Map<String, LiveQueryHostScenario.Deployment> deployments = new HashMap<>();

    private final boolean provisionPaimon;
    private final boolean provisionIceberg;

    private final Optional<LiveRetirementProvision> indexProvision;
    private final boolean combined;
    private final Optional<LiveShuffleAuthority> shuffleService;
    private final int definitionPurposes;

    private LiveProcessAuthority(boolean provisionPaimon, boolean provisionIceberg,
            Optional<LiveRetirementProvision> provision, boolean withShuffle) throws IOException {
        this.provisionIceberg = provisionIceberg;
        this.provisionPaimon = provisionPaimon;
        this.indexProvision = provision;
        combined = requests.readBoolean();
        boolean streams = requests.readBoolean();
        boolean materializations = requests.readBoolean();
        boolean generated = requests.readBoolean();
        applicationRoot = requests.readBoolean() ? Optional.of(Path.of(requests.readUTF()).toRealPath()) : Optional.empty();
        shuffleService = withShuffle ? Optional.of(new LiveShuffleAuthority(Path.of(requests.readUTF()),
                Path.of(requests.readUTF()), Path.of(requests.readUTF()), replies)) : Optional.empty();
        if (applicationRoot.isPresent() && shuffleService.isPresent()
                && !Files.isSameFile(applicationRoot.orElseThrow(), shuffleService.orElseThrow().clientRoot())) {
            throw new IOException("Fleet services have different ephemeral issuers");
        }
        if (applicationRoot.isPresent()) {
            if (!provisionIceberg || provision.isPresent() || provisionPaimon) {
                throw new IOException("Native publication requires an ordinary Iceberg bootstrap");
            }
            var pin = new byte[32];
            requests.readFully(pin);
            if (java.util.Arrays.equals(pin, new byte[32])) throw new IOException("Missing Native release signer");
            nativeRelease = Optional.of(pin);
        } else {
            nativeRelease = Optional.empty();
        }
        definitionPurposes = (streams ? 128 : 0) | (materializations ? 256 : 0) | (generated ? 512 : 0);
    }

    Optional<LiveShuffleAuthority> shuffleService() { return shuffleService; }
    int definitionPurposes() { return definitionPurposes; }

    Path userTrust(Path root, Path work) throws IOException {
        if (applicationRoot.isEmpty()) return root;
        // Only the application listener accepts this issuer. Internal Meta transport keeps its own CA.
        return Files.writeString(work.resolve("fleet-user-trust.pem"),
                Files.readString(root) + "\n" + Files.readString(applicationRoot.orElseThrow()),
                java.nio.file.StandardOpenOption.CREATE_NEW);
    }

    void coordinatorRegistry(MetaRoute route) {
        if (coordinatorRegistry != null) throw new IllegalStateException("Coordinator registry was already selected");
        coordinatorRegistry = java.util.Objects.requireNonNull(route);
    }
    Optional<LiveRetirementProvision> indexRetirement(){return indexProvision;}
    Optional<byte[]> nativeRelease() { return nativeRelease.map(byte[]::clone); }

    record NativeStep(int ordinal, java.time.Instant deadline, MetaCallDeadline budget) {}

    @FunctionalInterface
    interface NativeIssuer {
        int issue(MetaClient writerClient, CurrentCoordinatorEnrollment writer, CurrentCoordinatorEnrollment observer,
                VerifiedCoordinatorCatalogBaseline baseline, NativeStep step,
                DataInputStream request, DataOutputStream reply) throws Exception;
    }

    void nativeIssuer(CoordinatorMembershipSession reader,
            java.util.concurrent.Callable<CoordinatorMembershipSession> replacement, NativeIssuer issuer) {
        if (nativeIssuer != null || nativeRelease.isEmpty()) throw new IllegalStateException("No original Native release");
        nativeReader = java.util.Objects.requireNonNull(reader);
        replacementReader = java.util.Objects.requireNonNull(replacement);
        nativeIssuer = java.util.Objects.requireNonNull(issuer);
    }

    void nativeWriter(CoordinatorProcessIdentity process, RootRecoveryAuthorityClient.ActorReceipt actor,
            Runnable revoke) {
        if (nativeRelease.isEmpty() || nativeStep == 6 || !NATIVE_WRITER.equals(process.getCoordinatorId())) return;
        var participant = new Participant(process, actor.appliedRevision(),
                com.google.protobuf.ByteString.copyFrom(actor.certificateSha256()));
        if (enrollingRetainedReader) {
            if (!actor.active() || !successor(participant)) {
                throw new IllegalStateException("Reused the original Shuffle writer identity");
            }
            // The current SQL process is allowed to reauthenticate reads. Keep the original
            // signing participant and its revocation handle pinned to the old incarnation.
            return;
        }
        if (!actor.active() || nativeStep != 0 && (!writerRetired || nativeStep != 4
                || registeredWriter != null || !successor(participant))) {
            throw new IllegalStateException("Unexpected Native writer enrollment");
        }
        registeredWriter = participant;
        revokeNativeWriter = java.util.Objects.requireNonNull(revoke);
    }

    private boolean successor(Participant next) {
        var original = nativeParticipants.writer();
        return next.process().getCoordinatorId().equals(original.process().getCoordinatorId())
                && !next.process().equals(original.process()) && !next.leaf().equals(original.leaf())
                && Long.compareUnsigned(next.enrollment(), original.enrollment()) > 0;
    }

    private void retireNativeWriter() throws Exception {
        String name = requests.readUTF();
        var leaf = com.google.protobuf.ByteString.copyFrom(requests.readNBytes(32));
        if (!NATIVE_WRITER.equals(name) || nativeStep != 4 || writerRetired || revokeNativeWriter == null
                || !registeredWriter.equals(nativeParticipants.writer()) || !leaf.equals(registeredWriter.leaf())
                || !registeredWriter.process().equals(coordinatorIds.get(name))
                || !nativeParticipants.observer().process().equals(coordinatorIds.get(NATIVE_OBSERVER))) {
            throw new IOException("Expected the exact original Native writer and observer");
        }
        var witness = nativeParticipants.observer();
        try (var client = new MetaClient(coordinators.get(NATIVE_OBSERVER))) {
            var registry = client.coordinatorMembershipClient(coordinatorRegistry, witness.process());
            var limit = Duration.ofSeconds(10);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var member = registry.readEnrollment(end, budget).getEnrollment();
            if (!member.hasMemberFence() || !member.getMemberFence().getIdentity().equals(witness.process())
                    || !Participant.of(member).equals(witness)) {
                throw new IOException("Original Native observer unavailable");
            }
            requirePeer(registry, member, member, end, budget);
        }
        var revoke = revokeNativeWriter;
        revokeNativeWriter = null;
        revoke.run();
        writerRetired = true;
        registeredWriter = null;
        replies.write(leaf.toByteArray());
        replies.flush();
    }

    private void retireNativeReader() {
        var reader = nativeReader;
        nativeReader = null;
        if (reader == null || !reader.registeredLeaseLive()) return;
        reader.beginDrainForShutdown(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10)));
        reader.retireForShutdown(MetaCallDeadline.absoluteAfter(Duration.ofSeconds(10)));
    }

    private void qualifyNative() throws Exception {
        String writer = requests.readUTF(), observer = requests.readUTF();
        if (nativeIssuer == null || !NATIVE_WRITER.equals(writer) || !NATIVE_OBSERVER.equals(observer)
                || !coordinators.containsKey(writer) || !coordinators.containsKey(observer)) {
            throw new IOException("Missing original Native process deployment");
        }
        int step = requests.readUnsignedByte();
        if (step != nativeStep + 1 || step > 6) throw new IOException("Out-of-order Native qualification");
        var writerId = coordinatorIds.get(writer);
        var observerId = coordinatorIds.get(observer);
        if (writerId.getIncarnation().equals(observerId.getIncarnation())) throw new IOException("Shared Native incarnation");
        try (var first = new MetaClient(coordinators.get(writer));
             var second = new MetaClient(coordinators.get(observer))) {
            var limit = Duration.ofSeconds(10);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var writerRegistry = first.coordinatorMembershipClient(coordinatorRegistry, writerId);
            var observerRegistry = second.coordinatorMembershipClient(coordinatorRegistry, observerId);
            var producer = writerRegistry.readEnrollment(end, budget).getEnrollment();
            var witness = observerRegistry.readEnrollment(end, budget).getEnrollment();
            if (!producer.hasMemberFence() || !producer.getMemberFence().getIdentity().equals(writerId)
                    || !witness.hasMemberFence() || !witness.getMemberFence().getIdentity().equals(observerId)
                    || producer.getCertificateSha256().equals(witness.getCertificateSha256())) {
                throw new IOException("Changed original Native participants");
            }
            // Enrollment alone may name a drained or expired member. Require a current
            // Ready actor at each end under the other process's original fence.
            end = requirePeer(writerRegistry, producer, witness, end, budget);
            end = requirePeer(observerRegistry, witness, producer, end, budget);
            var participants = new NativeParticipants(Participant.of(producer), Participant.of(witness));
            if ((writerRole != Role.QUERY && writerRole != Role.COMBINED) || !participants.writer().equals(registeredWriter)) {
                throw new IOException("Unrecognized Native writer enrollment");
            }
            if (step == 5) {
                if (!writerRetired || nativeReader != null || !successor(participants.writer())
                        || !participants.observer().equals(nativeParticipants.observer())) {
                    throw new IOException("Native takeover requires a retired writer and the original observer");
                }
                nativeReader = replacementReader.call();
            }
            if (step == 1 || step == 5) {
                nativeReader.register(end);
                nativeParticipants = participants;
            }
            if (!participants.equals(nativeParticipants) || !nativeReader.registeredLeaseLive()) {
                throw new IOException("Native qualification lost its original participants or baseline reader");
            }
            var baseline = nativeReader.readCatalogBaseline(
                    new CoordinatorCatalogBaselineClient.Limits(128, 65_536, 128, 262_144), end);
            var expires = MetaWireCodec.decodeInstant(baseline.cut().getExpiresAt());
            budget.limit(expires);
            var current = new NativeStep(step, expires.isBefore(end) ? expires : end, budget);
            if (nativeIssuer.issue(first, producer, witness, baseline, current, requests, replies) != step) {
                throw new IOException("Native qualification reply differed from request");
            }
            nativeStep = step;
            if (step == 4 || step == 6) retireNativeReader();
        }
    }

    private static java.time.Instant requirePeer(CoordinatorMembershipClient client, CurrentCoordinatorEnrollment self,
            CurrentCoordinatorEnrollment peer, java.time.Instant end, MetaCallDeadline budget) throws IOException {
        var target = peer.getIdentity();
        var actual = client.readEndpoint(self.getMemberFence(),
                new org.pangrova.execution.api.ownership.ExecutionProcess(target.getCoordinatorId(), target.getIncarnation()),
                end, budget);
        if (actual.enrollmentRevision() != peer.getEnrollmentRevision()
                || !actual.certificateSha256().equals(java.util.HexFormat.of().formatHex(peer.getCertificateSha256().toByteArray()))) {
            throw new IOException("Changed Native peer enrollment");
        }
        return actual.expiresAt().isBefore(end) ? actual.expiresAt() : end;
    }

    public static void main(String[] args) throws Exception {
        boolean withShuffle = args.length > 5 && "shuffle-fleet".equals(args[args.length - 1]);
        if (withShuffle) args = java.util.Arrays.copyOf(args, args.length - 1);
        boolean iceberg = args.length == 6 && "iceberg-ordinary-first".equals(args[5]);
        boolean paimon=args.length==6&&"paimon-first-read".equals(args[5]);
        boolean index=args.length==10&&"index-retirement-v17".equals(args[5]);
        if (args.length != 5 && !paimon && !index && !iceberg) {
            throw new IllegalArgumentException("Unexpected authority fixture arguments");
        }
        var authority = new LiveProcessAuthority(paimon,iceberg,index?Optional.of(new LiveRetirementProvision(args[6],args[7],args[8],args[9])):Optional.empty(),withShuffle);
        System.setOut(System.err);
        var scenario = new LiveQueryHostScenario<>(args[1], args[2], args[3], args[4],
                false, true, authority.combined, Optional.of(authority), new LiveQueryHostScenario.Fleet<Void>(authority));
        RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
    }

    private List<String> names() throws IOException {
        var result = new ArrayList<String>();
        for (int remaining = requests.readUnsignedShort(); remaining > 0; remaining--) result.add(requests.readUTF());
        return List.copyOf(result);
    }

    @Override public List<Row> initialRows() throws IOException {
        var rows = new ArrayList<Row>();
        rows.add(SourceBootstrapCodec.aclAuthorizationRevision(1));
        int concurrent = requests.readInt();
        var tenant = requests.readUTF();
        var user = requests.readUTF();
        if(indexProvision.filter(v->!v.tenant.equals(tenant)).isPresent())throw new IOException("Retirement tenant differs from original roster");
        var catalogs = names();
        var schemas = names();
        var models = names();
        var limits = new TenantQueryLimits(concurrent, 2, 100, 40L << 30);
        rows.add(SourceBootstrapCodec.aclTenant(tenant, true, catalogs, schemas, limits));
        rows.add(SourceBootstrapCodec.sessionTenantRoster(tenant));
        var grants = new ArrayList<Grant>();
        long next = 1;
        for (var catalog : catalogs) grants.add(new Grant(next++, "ALL", "CATALOG", List.of(catalog)));
        for (var model : models) {
            grants.add(new Grant(next++, "MANAGE_MODEL", "MODEL", List.of(model)));
            grants.add(new Grant(next++, "USAGE_MODEL", "MODEL", List.of(model)));
        }
        LiveFileAuthority.addRole(rows, tenant, user, true, "spec_process_operator", grants);
        LiveFileAuthority.addRole(rows, tenant, requests.readUTF(), true, "spec_admin", List.of());
        if (requests.readBoolean()) {
            String writer = requests.readUTF();
            var exact = new Grant(next++, "INSERT", "TABLE", List.of(requests.readUTF(), "default", requests.readUTF()));
            LiveFileAuthority.addRole(rows, tenant, writer, false, "spec_target_insert", List.of(exact));
        }
        if (requests.readBoolean()) {
            var secondTenant = requests.readUTF();
            rows.add(SourceBootstrapCodec.aclTenant(secondTenant, true, catalogs, schemas, limits));
            rows.add(SourceBootstrapCodec.sessionTenantRoster(secondTenant));
            for (int index = 0; index < 2; index++) {
                var peer = new ArrayList<Grant>();
                for (var grant : grants) peer.add(new Grant(next++, grant.privilege(), grant.type(), grant.names()));
                LiveFileAuthority.addRole(rows, secondTenant, requests.readUTF(), index == 0, "spec_peer_" + index, peer);
            }
        }
        if (provisionPaimon) {
            var seed = LivePaimonFirstOccupant.read(requests, tenant, user);
            if (!catalogs.contains(seed.catalog())) throw new IOException("Paimon first source outside tenant");
            rows.addAll(seed.policies());
            firstCatalog = Optional.of(seed.installation());
        } else if (provisionIceberg) {
            var seed = LiveIcebergFirstOccupant.read(requests, tenant, user, catalogs, schemas);
            rows.addAll(seed.policies());
            firstCatalog = Optional.of(seed.installation());
        }
        return List.copyOf(rows);
    }

    @Override public Optional<Row> prepareReadPolicy() { return Optional.empty(); }

    @Override public void create(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution,
            MetaClient coordinator, MetaClient issuer, MetaClient provider) throws IOException {
        if (firstCatalog.isPresent()) firstCatalog.orElseThrow().install(session, source, execution, coordinator,
                issuer, provider, requests, replies);
        this.source = source;
        this.execution = execution;
    }

    @Override public void verifyRestart(CoordinatorMembershipSession reader, MetaClient coordinator,
            MetaRoute route, Runnable revokeReader) {
        throw new IllegalStateException("Independent processes own their restart");
    }

    /** Only the two original F27 rules, on the actual registered table in this isolated suite. */
    @FunctionalInterface
    interface LanceRuleInstallation {
        long install(LanceDeclarationClient.Name name,LanceDeclarationClient.Observed original,boolean mask,
                     java.util.List<LanceProtectedRead.Field> fields) throws Exception;
    }
    private LanceRuleInstallation lanceRules;
    void lanceRules(LanceRuleInstallation rules) {
        if(lanceRules!=null)throw new IllegalStateException("Lance rule installer already registered");
        lanceRules=java.util.Objects.requireNonNull(rules);
    }

    enum Role { QUERY, COMBINED, MAINTENANCE, WORKER }

    // The service, Coordinator and Workers share a fixture CA, never an application leaf.
    private Optional<TestTlsAuthority.Identity> application(String name, Role role) throws Exception {
        var activeRoot = applicationRoot.or(() -> shuffleService.map(LiveShuffleAuthority::clientRoot));
        if (activeRoot.isEmpty()) return Optional.empty();
        var issuer = activeRoot.orElseThrow().toRealPath();
        var chain = Path.of(requests.readUTF()).toRealPath();
        var key = Path.of(requests.readUTF()).toRealPath();
        if (!issuer.getParent().equals(chain.getParent()) || !issuer.getParent().equals(key.getParent())) {
            throw new IOException("Fleet application must use the suite's ephemeral issuer");
        }
        var root = certificate(issuer);
        var leaf = certificate(chain);
        root.checkValidity();
        if (root.getBasicConstraints() < 0) throw new IOException("Expected the application suite CA");
        leaf.checkValidity();
        leaf.verify(root.getPublicKey());
        String alias = chain.getFileName().toString();
        if (!alias.endsWith(".pem")) throw new IOException("Missing application identity");
        alias = alias.substring(0, alias.length() - 4);
        String suffix = role == Role.WORKER ? "-worker-[1-9][0-9]*" : "-process-coordinator";
        if (!name.matches("[a-z0-9][a-z0-9-]*" + suffix)) {
            throw new IOException("Fleet process name is incompatible with the requested role");
        }
        String owner = role == Role.WORKER ? name : name.replaceFirst("-process-coordinator$", "-coordinator");
        if (!applicationAlias(alias, owner) || !key.getFileName().toString().equals(alias + "-key.pem")
                || !leaf.getSubjectX500Principal().equals(new javax.security.auth.x500.X500Principal("CN=" + alias))
                || leaf.getBasicConstraints() != -1 || leaf.getExtendedKeyUsage() == null
                || !leaf.getExtendedKeyUsage().contains("1.3.6.1.5.5.7.3.2")
                || !leaf.getExtendedKeyUsage().contains("1.3.6.1.5.5.7.3.1")
                || (shuffleService.isPresent() && leaf.getPublicKey().equals(
                        certificate(shuffleService.orElseThrow().certificate()).getPublicKey()))
                || !processKeys.add(leaf.getPublicKey())) {
            throw new IOException("Fleet identity differs from the original application process");
        }
        return Optional.of(new TestTlsAuthority.Identity(chain, key));
    }

    private static boolean applicationAlias(String alias, String owner) {
        if (alias.equals(owner)) return true;
        if (!alias.startsWith(owner + "-")) return false;
        String rotation = alias.substring(owner.length() + 1);
        try {
            return java.util.UUID.fromString(rotation).toString().equals(rotation);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static X509Certificate certificate(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }

    @FunctionalInterface
    interface Enrollment {
        void issue(String name, int sequence, Role role, Optional<TestTlsAuthority.Identity> application) throws Exception;
    }

    void serve(Enrollment enrollment) throws Exception {
        try (AutoCloseable reader = this::retireNativeReader) {
            serveCommands(enrollment);
        }
    }

    private void serveCommands(Enrollment enrollment) throws Exception {
        int sequence = 0;
        while (true) {
            int command = requests.read();
            switch (command) {
                case -1 -> { return; }
                case 97 -> {
                    var name = requests.readUTF();
                    var role = Role.valueOf(requests.readUTF());
                    if (shuffleService.isEmpty() || nativeRelease.isEmpty() || nativeStep != 4
                            || writerRetired || role != Role.QUERY || role != writerRole
                            || !NATIVE_WRITER.equals(name) || nativeParticipants == null
                            || !nativeParticipants.writer().equals(registeredWriter)) {
                        throw new IOException("Expected an installed Shuffle reader recovery");
                    }
                    enrollingRetainedReader = true;
                    try {
                        enrollment.issue(name, ++sequence, role, application(name, role));
                    } finally {
                        enrollingRetainedReader = false;
                    }
                }
                case 1 -> {
                    var name = requests.readUTF();
                    var role = Role.valueOf(requests.readUTF());
                    if (nativeStep == 0 && NATIVE_WRITER.equals(name)) writerRole = role;
                    if (nativeStep > 0 && nativeStep < 6 && (NATIVE_OBSERVER.equals(name) || NATIVE_WRITER.equals(name)
                            && (!writerRetired || nativeStep != 4 || registeredWriter != null || role != writerRole))) {
                        throw new IOException("Unexpected Native qualification process replacement");
                    }
                    enrollment.issue(name, ++sequence, role, application(name, role));
                }
                case 3 -> usage();
                case 4 -> worker();
                case 69 -> {
                    var enrolled=coordinators.get(requests.readUTF());
                    if(enrolled==null)throw new IOException("Missing enrolled Native index observer");
                    String user=requests.readUTF(),tenant=requests.readUTF(),catalog=requests.readUTF(),schema=requests.readUTF(),table=requests.readUTF(),name=requests.readUTF();
                    String incarnation=requests.readUTF();long catalogRevision=requests.readLong();
                    var uuid=java.util.UUID.fromString(requests.readUTF());
                    var snapshot=new IcebergInputReader.Snapshot(requests.readLong(),requests.readLong(),requests.readUTF());
                    try(var client=new MetaClient(enrolled)){
                        var cut=NativeIndexAcceptance.observe(client.sourceCatalogAuthority(source), client.indexAuthority(source), client.generationJobs(source),
                                tenant,user,catalog,schema,table,name,Optional.of(new NativeIndexAcceptance.Expected(incarnation,catalogRevision,uuid,snapshot)));
                        NativeIndexAcceptance.write(replies,cut);
                    }
                }
                case 85 -> {
                    var p=indexProvision.orElseThrow(()->new IOException("No original retirement bootstrap"));
                    var name=requests.readUTF();var id=coordinatorIds.get(name);var config=coordinators.get(name);
                    if(!name.equals(p.coordinator)||id==null||config==null)throw new IOException("Wrong original retirement deployment");
                    try(var client=new MetaClient(config)){
                        var limit=Duration.ofSeconds(10);var end=MetaCallDeadline.absoluteAfter(limit);
                        var member=client.coordinatorMembershipClient(coordinatorRegistry,id).readEnrollment(end,MetaCallDeadline.start(end,limit));
                        if(!member.hasEnrollment()||!member.getEnrollment().hasMemberFence()
                                ||!member.getEnrollment().getMemberFence().getIdentity().equals(id))throw new IOException("No original authenticated retirement enrollment");
                        p.issueOriginal(source,member.getEnrollment(),requests,replies);
                    }
                }
                case 86 -> {
                    var name=requests.readUTF();var id=coordinatorIds.get(name);var config=coordinators.get(name);
                    if(id==null||config==null)throw new IOException("Missing enrolled original index auditor");
                    try(var client=new MetaClient(config)){
                        var limit=java.time.Duration.ofSeconds(10);var end=MetaCallDeadline.absoluteAfter(limit);
                        var budget=MetaCallDeadline.start(end,limit);
                        var member=client.coordinatorMembershipClient(coordinatorRegistry,id).readEnrollment(end,budget);
                        if(!member.hasEnrollment()||!member.getEnrollment().hasMemberFence()
                                ||!member.getEnrollment().getMemberFence().getIdentity().equals(id))
                            throw new IOException("Unconfirmed original index auditor");
                        LiveSealedTextIndex.read(client,source,member.getEnrollment(),requests,replies,end,budget);
                    }
                }
                case 75 -> {
                    var enrolled=coordinators.get(requests.readUTF());
                    if(enrolled==null)throw new IOException("Missing authenticated original commit observer");
                    try(var client=new MetaClient(enrolled)){new LiveRemoteRTree(client,source).observeCommitDrivenBloom(requests,replies);}
                }
                case 89 -> {
                    var enrolled = coordinators.get(requests.readUTF());
                    if (enrolled == null) throw new IOException("Missing enrolled OSS hash observer");
                    try (var client = new MetaClient(enrolled)) {
                        new LiveRemoteRTree(client, source).observeOssHash(requests, replies);
                    }
                }
                case 65 -> {
                    var enrolled = coordinators.get(requests.readUTF());
                    if (enrolled == null) throw new IOException("Missing original index observer");
                    try (var client = new MetaClient(enrolled)) {
                        new LiveRemoteRTree(client, source).observe(requests, replies);
                    }
                }
                case 93, 94 -> paimonIndex(command == 94);
                case 95 -> qualifyNative();
                case 96 -> retireNativeWriter();
                case 60 -> paimon();
                case 61 -> {
                    var name = requests.readUTF();
                    var enrolled = coordinators.get(name);
                    var deployment = deployments.get(name);
                    if (enrolled == null || deployment == null) throw new IOException("Missing compaction observer");
                    try (var client = new MetaClient(enrolled);
                            var taskWindow = deployment.connectTaskWindow()) {
                        new LiveProcessCompaction(client, taskWindow, source, execution, replies).page(requests);
                    }
                }
                case 5 -> catalog(false);
                case 50 -> catalog(true);
                case 40 -> stream();
                case 41 -> publication();
                case 72 -> materializationPhysical(false);
                case 76 -> materializationPhysical(true);
                case 79 -> materializationPinState();
                case 42 -> eventHead();
                case 43 -> generationReports();
                case 64 -> new LiveGeneratedAppend(coordinatorRegistry, source, execution, coordinators, coordinatorIds)
                        .observe(requests, replies);
                case 44 -> datasetEvidence();
                case 84, 90 -> {
                    var name=requests.readUTF();
                    var enrolled=coordinators.get(name);
                    var deployment=deployments.get(name);
                    if(enrolled==null || deployment==null)throw new IOException("Missing original Dataset query observer");
                    try(var client=new MetaClient(enrolled);
                            var taskWindow=deployment.connectTaskWindow()) {
                        new LiveOriginalDatasetBlobRead(client,taskWindow,source,execution)
                                .observe(requests,replies,command==90);
                    }
                }
                case 70, 73 -> datasetPhysicalOriginal(command == 73);
                case 66 -> {
                    var enrolled = coordinators.get(requests.readUTF());
                    if (enrolled == null) throw new IOException("Missing derived Dataset observer");
                    try (var client = new MetaClient(enrolled)) {
                        new LiveDerivedStageMedia(client, source, execution).observe(requests, replies);
                    }
                }
                case 30, 33 -> history(command == 33);
                case 68 -> history(false, true);
                case 31 -> securityEvents();
                case 32 -> shuffle();
                case 20, 21, 22, 23, 24, 25, 26, 27, 62, 63, 71, 67, 74, 77, 78, 91, 92 -> files(command);
                default -> throw new IOException("Unexpected process command");
            }
            replies.flush();
        }
    }


    private void paimonIndex(boolean retained) throws IOException {
        var name = requests.readUTF();
        var id = coordinatorIds.get(name);
        var config = coordinators.get(name);
        if (id == null || config == null) throw new IOException("Missing enrolled index observer");
        String user = requests.readUTF(), tenant = requests.readUTF(), catalog = requests.readUTF(),
                schema = requests.readUTF(), table = requests.readUTF(), index = requests.readUTF();
        int generation = retained ? requests.readInt() : 0;
        try (var client = new MetaClient(config)) {
            var limit = Duration.ofSeconds(10);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
            var acl = client.sourceCatalogAuthority(source).readCatalogAcl(tenant, user, Optional.of(check),
                    OptionalLong.empty(), end, budget);
            if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                    || !current.observation().authorized()
                    || !current.observation().canAlterAllTables(catalog, schema)) {
                throw new IOException("Index observer is not authorized for the exact table");
            }
            var deployment = current.observation().findCatalog(catalog)
                    .orElseThrow(() -> new IOException("Missing original index catalog"));
            var scope = new org.pangrova.metastore.client.IndexAuthorityClient.Scope(tenant, user,
                    current.observation().authorizationRevision(), catalog, deployment.incarnation(),
                    deployment.revision(), schema, table);
            var authority = client.indexAuthority(source);
            if (!retained) {
                if (!(authority.read(scope, end, budget) instanceof IndexAuthorityClient.Directory directory)) {
                    throw new IOException("Original Meta index directory is unavailable");
                }
                Optional<IndexPublication> publication = Optional.empty();
                var matched = directory.rows().stream().filter(row -> row.definition().name().equals(index))
                        .findFirst();
                if (matched.isPresent()) {
                    var row = matched.get();
                    var detail = authority.read(scope,
                            Optional.of(new IndexAuthorityClient.Generation(row.id(), row.generation())), end, budget);
                    if (detail instanceof IndexAuthorityClient.Directory selected) publication = selected.publication();
                }
                IndexObservationWire.writeDirectory(replies, new IndexObservationWire.Directory(
                        directory.tableUuid(), directory.revision(),
                        directory.rows().stream().map(IndexObservationWire::row).toList(),
                        publication.map(IndexObservationWire::publication)));
            } else {
                var selected = authority.readRetained(scope,
                        new IndexAuthorityClient.Generation(java.util.UUID.fromString(index), generation), end, budget);
                if (!(selected instanceof IndexAuthorityClient.RetainedGeneration original)) {
                    throw new IOException("Original retained Meta index generation is unavailable");
                }
                IndexObservationWire.writeRetained(replies, new IndexObservationWire.Retained(
                        original.tableId(), IndexObservationWire.row(original.declaration()), original.dropped(),
                        IndexObservationWire.publication(original.original()), original.sourceProtectedThrough()));
            }
        } catch (Exception failure) {
            if (failure instanceof IOException io) throw io;
            throw new IOException("Original Meta index observation failed", failure);
        }
    }

    private void exact(org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt receipt) throws IOException {
        var revision = receipt.revision();
        replies.writeUTF(receipt.uri());
        replies.writeUTF(revision.objectKey());
        replies.writeUTF(revision.versionId());
        replies.writeLong(revision.sizeBytes());
        replies.writeUTF(receipt.sha256());
    }

    private void icebergObject(TransferObject member) throws IOException {
        var revision = member.revision();
        replies.writeUTF(revision.provider().name());
        replies.writeUTF(revision.scopeSha256());
        replies.writeUTF(revision.objectKey());
        replies.writeUTF(revision.versionId());
        replies.writeLong(revision.sizeBytes());
        replies.writeUTF(member.contentSha256());
    }

    private void worker() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        var id = requests.readUTF();
        if (coordinator == null || !workers.containsKey(id)) throw new IOException("Missing enrolled process");
        try (var client = new MetaClient(coordinator);
                var discovery = client.registryDiscovery(workerRegistry, 1, 512 * 1024, 16,
                        4 * 1024 * 1024, Duration.ofSeconds(30))) {
            var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
            var roster = discovery.resync(end);
            var member = roster.members().get(id);
            if (member == null || member.transportFenced()
                    || member.lease().lifecycle() != WorkerRegistryWatchProjection.Lifecycle.READY
                    || !member.lease().expiresAt().isAfter(roster.cut().observedAt())
                    || !workers.get(id).equals(member.registration().registration().getIdentity())) {
                replies.writeBoolean(false);
                return;
            }
            var sample = discovery.readWorkerTelemetry(member, end);
            if (sample.isEmpty() || sample.get().availableMemoryBytes() <= 0
                    || !"NONE".equals(sample.get().memoryPressure()) || discovery.selected().isEmpty()) {
                replies.writeBoolean(false);
                return;
            }
            replies.writeBoolean(true);
            replies.writeLong(member.lease().staticRevision());
            member.registration().registration().writeDelimitedTo(replies);
        }
    }

    private void files(int command) throws IOException {
        var id = coordinatorIds.get(requests.readUTF());
        if (id == null) throw new IOException("Missing enrolled file authority");
        try (var client = new MetaClient(coordinators.get(id.getCoordinatorId()))) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var workflow = MetaCallDeadline.start(end, limit);
            var enrollment = client.coordinatorMembershipClient(coordinatorRegistry, id).readEnrollment(end, workflow);
            if (!enrollment.hasEnrollment()) throw new IOException("File authority enrollment missing");
            var member = enrollment.getEnrollment();
            var actor = new SourceCoordinatorActor(member.getCertificateSha256().toByteArray(),
                    member.getEnrollmentRevision(), id.getCoordinatorId(), id.getIncarnation());
            var files = client.fileRegistryAuthority(source);
            if (command == 62) {
                if (!member.hasMemberFence() || !member.getMemberFence().getIdentity().equals(id)) {
                    throw new IOException("Missing original enrolled Stage observer");
                }
                new LivePublishedStage(client, execution, client.executionOwner(execution, member.getMemberFence(), 256),
                        files.stageImports(), actor).observe(requests, replies, end, workflow);
            } else if (command == 24) {
                var store = client.tableMaintenance(source);
                var key = java.util.UUID.fromString(requests.readUTF());
                var encoded = requests.readBoolean()
                        ? store.summary(key, end, workflow) : store.run(key, end, workflow);
                workflow.requireLive();
                replies.writeBoolean(encoded.isPresent());
                if (encoded.isPresent()) {
                    var frame = encoded.orElseThrow();
                    replies.writeInt(frame.size());
                    frame.writeTo(replies);
                }
            } else if (command == 20) {
                var name = requests.readUTF();
                var type = org.pangrova.common.enums.StorageType.valueOf(requests.readUTF());
                var bucket = requests.readUTF();
                var prefix = requests.readUTF();
                var endpoint = requests.readUTF();
                var region = requests.readUTF();
                var options = new HashMap<String, String>();
                for (int n = requests.readUnsignedShort(); n > 0; n--) {
                    if (options.put(requests.readUTF(), requests.readUTF()) != null) {
                        throw new IOException("Duplicate storage option");
                    }
                }
                var profile = new SourceFileRegistryIntentCodec.StorageProfile(name, type, bucket, prefix,
                        endpoint, region, options);
                var change = MetadataConfirmedWriteRequest.storageProfileDefinition(
                        new org.pangrova.metastore.api.MetadataWriteSchema("storage-profile", "definition", 1),
                        actor, new SourceFileRegistryIntentCodec.CreateIfAbsent(profile),
                        SourceFileRegistryIntentCodec.newOperationId(), end);
                if (!(files.mutateStorageProfile(change, workflow) instanceof FileRegistryAuthorityClient.Applied<?> applied)
                        || !applied.changed()) throw new IOException("Failed to create original profile");
                var read = files.findStorageProfileCurrent(name, end, workflow);
                if (!(read instanceof FileRegistryAuthorityClient.Found<FileRegistryAuthorityClient.StorageProfileSnapshot> current)
                        || !current.value().equals(applied.value())) throw new IOException("Profile replaced");
                replies.writeUTF(current.value().incarnationId().toString());
                replies.writeLong(current.value().revision());
            } else if (command == 21) {
                var stage = files.findFileSpaceByName(SourceFileRegistryIntentCodec.SpaceType.STAGE,
                        requests.readUTF(), requests.readUTF(), requests.readUTF(), end, workflow);
                if (!(stage instanceof FileRegistryAuthorityClient.Found<FileRegistryAuthorityClient.FileSpaceSnapshot> row)) {
                    throw new IOException("Stage unavailable");
                }
                var value = row.value();
                replies.writeUTF(value.id().toString());
                replies.writeBoolean(value.external());
                replies.writeUTF(value.storageProfile());
                replies.writeUTF(value.location());
                replies.writeUTF(value.managedRoot());
                replies.writeBoolean(value.directoryEnabled());
                replies.writeUTF(value.comment());
                replies.writeUTF(value.owner());
                replies.writeUTF(value.createdAt().toString());
                replies.writeUTF(value.updatedAt().toString());
            } else {
                var principal = requests.readUTF();
                var tenant = requests.readUTF();
                var catalogName = requests.readUTF();
                var schema = requests.readUTF();
                var table = requests.readUTF();
                var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,
                        catalogName, schema, table);
                var acl = client.sourceCatalogAuthority(source).readCatalogAcl(tenant, principal,
                        Optional.of(check), OptionalLong.empty(), end, workflow);
                if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                        || !current.observation().authorized()) throw new IOException("Source table is not authorized");
                var catalog = current.observation().findCatalog(catalogName).orElseThrow();
                if (command == 91) {
                    var inc=requests.readUTF();var revision=requests.readLong();var uuid=java.util.UUID.fromString(requests.readUTF());
                    var head=requests.readLong();var snap=requests.readLong();
                    if (!catalog.incarnation().equals(inc)||catalog.revision()!=revision)
                        throw new IOException("Original Iceberg catalog incarnation changed");
                    long aclCut=current.observation().authorizationRevision();
                    var original=client.managedIcebergCatalogAuthority(source).retainedOriginal(tenant,principal,catalogName,inc,
                            revision,schema,table,uuid,head,snap,aclCut,end,workflow);
                    var confirmed=client.sourceCatalogAuthority(source).readCatalogAcl(tenant,principal,Optional.of(check),OptionalLong.of(aclCut),end,workflow);
                    if(!(confirmed instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl same)||!same.observation().authorized()
                            ||same.observation().findCatalog(catalogName).filter(catalog::equals).isEmpty())throw new IOException("Retained Iceberg ACL changed");
                    current.requireLive();same.requireLive();workflow.requireLive();
                    var bytes=original.projection().toByteArray();
                    if(bytes.length==0||bytes.length>48*1024)throw new IOException("Unbounded original Iceberg projection");
                    replies.writeLong(aclCut);replies.writeLong(original.expiresAt().getEpochSecond());replies.writeInt(original.expiresAt().getNano());
                    replies.writeInt(bytes.length);replies.write(bytes);
                } else if (command == 27) {
                    var owner = client.managedIcebergCatalogAuthority(source);
                    var pointer = owner.read(tenant, principal, catalogName, catalog.incarnation(), catalog.revision(),
                            new ManagedIcebergCatalogAuthorityClient.LoadTable(schema, table), end, workflow);
                    if (!(pointer instanceof ManagedIcebergCatalogAuthorityClient.Observation row)
                            || row.value().tables().size() != (row.value().present()?1:0)) {
                        throw new IOException("Unavailable authorized current Iceberg catalog");
                    }
                    var confirmed=client.sourceCatalogAuthority(source).readCatalogAcl(tenant,principal,Optional.of(check),
                            OptionalLong.of(current.observation().authorizationRevision()),end,workflow);
                    if (!(confirmed instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl same)||!same.observation().authorized()
                            ||same.observation().findCatalog(catalogName).filter(catalog::equals).isEmpty())
                        throw new IOException("Changed authorized Iceberg catalog");
                    same.requireLive();current.requireLive();workflow.requireLive();
                    if (!row.value().present()) {replies.writeBoolean(false);return;}
                    var value=row.value().tables().get(0);
                    if(!value.namespace().equals(schema)||!value.table().equals(table))throw new IOException("Foreign Iceberg pointer");
                    replies.writeBoolean(true);
                    replies.writeUTF(catalog.incarnation());
                    replies.writeLong(catalog.revision());
                    replies.writeUTF(value.tableUuid());
                    replies.writeUTF(value.location());
                    replies.writeUTF(value.metadataLocation());
                    replies.writeLong(value.headRevision());
                    return;
                }
                if (command == 26) {
                    var target = new IcebergInputReader.Target(tenant, principal,
                            current.observation().authorizationRevision(), catalogName, catalog.incarnation(),
                            catalog.revision(), schema, table);
                    var result = client.managedIcebergCatalogAuthority(source).inputs().read(target,
                            Optional.empty(), Optional.empty(), Optional.empty(), end, workflow);
                    if (!(result instanceof IcebergInputReader.Input input)) {
                        throw new IOException("No authorized Iceberg head");
                    }
                    current.requireLive();
                    replies.writeUTF(catalog.incarnation());
                    replies.writeLong(catalog.revision());
                    replies.writeUTF(input.uuid().toString());
                    replies.writeLong(input.snapshot().snapshotId());
                    replies.writeLong(input.snapshot().headRevision());
                    replies.writeUTF(input.snapshot().headSha256());
                    replies.writeUTF(input.table().location());
                    replies.writeUTF(input.table().metadataLocation());
                    icebergObject(new TransferObject(input.metadata(), input.metadataSha256()));
                    replies.writeInt(input.members().size());
                    for (var exactMember : input.members()) icebergObject(exactMember.object());
                    return;
                }
                if (command == 25) {
                    var scope = new ExternalRegistrationClient.Scope(principal,
                            current.observation().authorizationRevision(), tenant, catalogName,
                            catalog.incarnation(), catalog.revision(), schema, table);
                    var result = files.externalRegistrations().select(scope, end, workflow, current::requireLive);
                    current.requireLive();
                    if (result instanceof FileRegistryAuthorityClient.Missing<ExternalRegistrationClient.Publication>) {
                        replies.writeInt(0);
                    } else if (result instanceof FileRegistryAuthorityClient.Found<ExternalRegistrationClient.Publication> found) {
                        var record = found.value().registration();
                        var snapshot = record.snapshot();
                        replies.writeInt(record.evidence().size());
                        record.evidence().writeTo(replies);
                        replies.writeUTF(record.id().toString());
                        replies.writeUTF(snapshot.tenant());
                        replies.writeUTF(snapshot.datasetUri());
                        replies.writeLong(snapshot.version());
                        replies.writeUTF(snapshot.manifestPath());
                        snapshot.manifestSha256().writeTo(replies);
                        snapshot.schemaSha256().writeTo(replies);
                    } else {
                        throw new IOException("External registration cannot be confirmed");
                    }
                    return;
                }
                var target = new LanceDeclarationClient.Name(tenant, principal, current.observation().authorizationRevision(),
                        catalogName, catalog.incarnation(), catalog.revision(), schema, table);
                var declarations = client.sourcePublicationAuthority(source).lanceDeclarations();
                if (command == 67) {
                    long version = requests.readLong();
                    if (version <= 0) throw new IOException("Expected one original retained version");
                    var accepted = declarations.retainedBlob(actor, target, version, end, workflow);
                    var origin = accepted.retention().orElseThrow();
                    current.requireLive(); workflow.requireLive();
                    replies.writeUTF(accepted.queryId()); replies.writeUTF(accepted.commitFingerprint());
                    replies.writeLong(accepted.version()); replies.writeLong(accepted.rows());
                    replies.writeInt(accepted.fieldId()); replies.writeUTF(accepted.uri());
                    replies.writeUTF(accepted.storageScope()); replies.writeBoolean(accepted.currentHead());
                    exact(accepted.manifest()); exact(origin.pack()); replies.writeUTF(origin.acceptedAt().toString());
                    replies.writeLong(origin.acceptedRevision());
                    replies.writeUTF(origin.parentFingerprint().orElse("")); replies.writeUTF(origin.parentPackSha256().orElse(""));
                    replies.writeUTF(origin.indexSha256()); replies.writeLong(origin.indexBytes());
                    replies.writeBoolean(origin.liveRevision().isPresent());
                    if(origin.liveRevision().isPresent())replies.writeLong(origin.liveRevision().getAsLong());
                    return;
                }
                if (command == 77 || command == 78) {
                    var deployment = requests.readUTF();
                    long revision = requests.readLong();
                    var uuid = java.util.UUID.fromString(requests.readUTF());
                    var physical = requests.readUTF();
                    var uri = requests.readUTF();
                    if (!catalog.incarnation().equals(deployment) || catalog.revision()!=revision) {
                        throw new IOException("Original Blob deployment changed");
                    }
                    if (command == 78) {
                        long headVersion=requests.readLong(); String fingerprint=requests.readUTF();
                        var r=requests.readBoolean()?Optional.of(new LanceDeclarationClient.ReleaseQuery(
                                requests.readLong(),requests.readUTF(),requests.readLong())):Optional.<LanceDeclarationClient.ReleaseQuery>empty();
                        var audit = declarations.blobVersionAudit(actor,target,uuid,physical,uri,
                                headVersion,fingerprint,r,end,workflow);
                        current.requireLive(); workflow.requireLive();
                        replies.writeLong(audit.headVersion()); replies.writeLong(audit.retainedMediaPins());
                        replies.writeInt(audit.versions().size());
                        for (var item : audit.versions()) {
                            replies.writeLong(item.version()); replies.writeLong(item.rows()); replies.writeLong(item.verifiedMedia());
                        }
                        replies.writeBoolean(audit.release().isPresent());
                        if (audit.release().isPresent()) {
                            var released=audit.release().orElseThrow();
                            replies.writeLong(released.acquiredRevision()); replies.writeLong(released.retiredAnchorRevision());
                            replies.writeLong(released.terminalTimestampMillis());
                        }
                        return;
                    }
                    var counts = declarations.blobCustodyCounts(actor,target,uuid,physical,uri,end,workflow);
                    current.requireLive();
                    workflow.requireLive();
                    replies.writeLong(counts.declaredRevision());
                    replies.writeLong(counts.allocated());
                    replies.writeLong(counts.accepted());
                    return;
                }
                if (command == 63) {
                    long version = requests.readLong();
                    String execution = requests.readUTF();
                    String fingerprint = requests.readUTF();
                    var accepted = declarations.acceptedBlob(actor, target, version, Optional.of(execution),
                            Optional.empty(), end, workflow);
                    if (!accepted.commitFingerprint().equals(fingerprint)) throw new IOException("Foreign Blob original");
                    current.requireLive();
                    workflow.requireLive();
                    replies.writeUTF(accepted.queryId());
                    replies.writeUTF(accepted.commitFingerprint());
                    replies.writeLong(accepted.version());
                    replies.writeLong(accepted.rows());
                    replies.writeInt(accepted.fieldId());
                    replies.writeUTF(accepted.uri());
                    replies.writeUTF(accepted.storageScope());
                    replies.writeBoolean(accepted.currentHead());
                    exact(accepted.manifest());
                    var stage=accepted.originalStage().orElseThrow();
                    replies.writeUTF(stage.stageRequest());replies.writeUTF(stage.retirement());replies.writeUTF(stage.candidateObservation());
                    return;
                }
                var head = declarations.read(actor, target, end, workflow);
                if (command == 92) {
                    current.requireLive();
                    workflow.requireLive();
                    replies.writeUTF(head.uuid().toString());
                    replies.writeLong(head.generation());
                    replies.writeLong(head.revision());
                    replies.writeLong(head.version());
                    replies.writeLong(head.rows());
                    replies.writeUTF(java.util.HexFormat.of().formatHex(head.schema().toByteArray()));
                    replies.writeUTF(head.physicalId());
                    replies.writeUTF(head.uri());
                    replies.writeUTF(head.storageScope());
                    replies.writeUTF(head.payloadSha256());
                    replies.writeBoolean(head.parent().isPresent());
                    if (head.parent().isPresent()) {
                        var parent = head.parent().orElseThrow();
                        replies.writeUTF(parent.fingerprint());
                        exact(parent.manifest());
                    }
                    replies.writeBoolean(head.blobParent().isPresent());
                    if (head.blobParent().isPresent()) {
                        var blob = head.blobParent().orElseThrow();
                        replies.writeUTF(blob.execution());
                        replies.writeUTF(blob.fingerprint());
                        exact(blob.manifest());
                        replies.writeUTF(blob.extentRoot());
                        replies.writeUTF(blob.rowRoot());
                        replies.writeLong(blob.members());
                        replies.writeLong(blob.dataBytes());
                        replies.writeInt(blob.field());
                        replies.writeUTF(blob.semanticSchema());
                        replies.writeUTF(blob.nativeMetadata());
                    }
                    return;
                }
                if(command==74){
                    boolean masked=requests.readBoolean();long version=requests.readLong();String fingerprint=requests.readUTF();
                    String manifest=requests.readUTF();int count=requests.readUnsignedShort();
                    if(count==0||count>256)throw new IOException("Expected an exact native field roster");
                    var fields=new java.util.ArrayList<LanceProtectedRead.Field>(count);
                    for(int i=0;i<count;i++)fields.add(new LanceProtectedRead.Field(requests.readInt(),requests.readUTF()));
                    if(lanceRules==null || !"lance_physical".equals(catalogName) || !"default".equals(schema) || !"records".equals(table)
                            || head.version()!=version || version<=0) {
                        throw new IOException("Invalid F27 scope or original version");
                    }
                    if(masked){
                        var p=head.parent().orElseThrow();if(!p.fingerprint().equals(fingerprint)||!p.manifest().sha256().equals(manifest))throw new IOException("Ordinary parent changed");
                    }else{
                        var p=head.blobParent().orElseThrow();if(!p.fingerprint().equals(fingerprint)||!p.manifest().sha256().equals(manifest))throw new IOException("Blob parent changed");
                    }
                    current.requireLive();workflow.requireLive();
                    try {replies.writeLong(lanceRules.install(target,head,masked,fields));}
                    catch(Exception failure){throw new IOException("Original signed F27 rule was not installed",failure);}
                    return;
                }
                if (command == 71) {
                    current.requireLive();
                    workflow.requireLive();
                    replies.writeUTF(head.uuid().toString());
                    replies.writeLong(head.version());
                    replies.writeLong(head.rows());
                    replies.writeLong(head.revision());
                    replies.writeUTF(catalog.incarnation()); replies.writeLong(catalog.revision());
                    replies.writeUTF(head.physicalId()); replies.writeUTF(head.uri());
                    replies.writeUTF(head.blobParent().map(LanceDeclarationClient.BlobParent::fingerprint).orElse(""));
                    replies.writeLong(current.observation().authorizationRevision());
                    return;
                }
                var snapshot = command == 23 ? declarations.originalMembers(actor, target, head, end, workflow) : null;
                current.requireLive();
                replies.writeUTF(head.uuid().toString());
                replies.writeUTF(head.physicalId());
                replies.writeUTF(catalog.incarnation());
                replies.writeLong(catalog.revision());
                replies.writeLong(head.version());
                if (snapshot != null) {
                    var parent = head.parent().orElseThrow();
                    current.requireLive();
                    replies.writeUTF(head.uri());
                    replies.writeUTF(head.storageScope());
                    replies.writeLong(head.generation());
                    replies.writeLong(head.rows());
                    replies.writeUTF(java.util.HexFormat.of().formatHex(head.schema().toByteArray()));
                    replies.writeUTF(parent.fingerprint());
                    exact(parent.manifest());
                    replies.writeInt(snapshot.data().size());
                    for (var row : snapshot.data()) exact(row);
                }
            }
        }
    }

    private void generationReports() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing generation Coordinator");
        String principal = requests.readUTF();
        String tenant = requests.readUTF();
        String job = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(30);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var catalogs = client.sourceCatalogAuthority(source);
            var membership = catalogs.readTenantMembership(principal, OptionalLong.empty(), end, budget);
            if (!(membership instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                    || !tenant.equals(active.tenant())) throw new IOException("Unexpected generation tenant");
            var jobs = client.generationJobs(source);
            var work = jobs.work(tenant, job, end, budget).orElseThrow();
            var original = work.original();
            if (!tenant.equals(original.tenant()) || !job.equals(original.job())
                    || !principal.equals(original.principal()) || !"EXPORT".equals(original.executionKind())) {
                throw new IOException("Unexpected original generation submission");
            }
            var published = work.publication().orElseThrow();
            var pages = work.initial();
            if (pages.isEmpty() || pages.size() != original.pages().size()) {
                throw new IOException("Incomplete generation stage");
            }
            var receipts = new java.util.ArrayList<GenerationClient.Completion>();
            for (int rank = 0; rank < pages.size(); rank++) {
                receipts.add(jobs.completion(work, rank, end, budget).orElseThrow());
            }
            var grants = new java.util.ArrayList<SourceCatalogAuthorityClient.VerifiedCatalogAcl>();
            for (var access : original.permissions()) {
                if (!access.privilege().equals("SELECT")) continue;
                var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,
                        access.catalog(), access.schema(), access.table());
                var acl = catalogs.readCatalogAcl(tenant, principal, Optional.of(check),
                        OptionalLong.of(active.authorizationRevision()), end, budget);
                if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                        || !current.observation().authorized()) throw new IOException("Export input revoked");
                grants.add(current);
            }
            if (grants.isEmpty()) throw new IOException("Missing export sources");
            active.requireLive();
            for (var grant : grants) grant.requireLive();
            replies.writeUTF(published.reports());
            replies.writeInt(pages.size());
            for (int rank = 0; rank < pages.size(); rank++) {
                var page = pages.get(rank);
                var receipt = receipts.get(rank);
                replies.writeInt(page.stage());
                replies.writeInt(page.partition());
                replies.writeInt(receipt.attempt().size());
                receipt.attempt().writeTo(replies);
                replies.writeInt(receipt.report().size());
                receipt.report().writeTo(replies);
            }
        }
    }

    private void materializationPhysical(boolean retained) throws IOException {
        var coordinator=coordinators.get(requests.readUTF());
        if(coordinator==null)throw new IOException("Missing original physical publication Coordinator");
        String principal=requests.readUTF(),tenant=requests.readUTF();
        var name=new MaterializationAuthorityClient.Name(requests.readUTF(),requests.readUTF(),requests.readUTF());
        var expected=java.util.UUID.fromString(requests.readUTF());
        try(var client=new MetaClient(coordinator)){
            var limit=Duration.ofSeconds(20);
            var end=MetaCallDeadline.absoluteAfter(limit);
            var budget=MetaCallDeadline.start(end,limit);
            var membership=client.sourceCatalogAuthority(source).readTenantMembership(principal,
                    OptionalLong.empty(),end,budget);
            if(!(membership instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                    ||!tenant.equals(active.tenant()))throw new IOException("Missing current materialization tenant");
            var scope=new MaterializationAuthorityClient.Scope(tenant,principal,active.authorizationRevision(),0);
            var authority=client.materializationAuthority(source);
            if(retained){
                var original=authority.retained(scope,name,expected,end,budget);
                active.requireLive();budget.requireLive();original.wire().writeDelimitedTo(replies);
            }else{
                var physical=authority.physical(scope,name,expected,end,budget);
                active.requireLive();budget.requireLive();physical.wire().writeDelimitedTo(replies);
            }
        }
    }

    private void materializationPinState() throws IOException {
        var coordinator=coordinators.get(requests.readUTF());
        if(coordinator==null)throw new IOException("Missing original query pin Coordinator");
        String principal=requests.readUTF(),tenant=requests.readUTF();
        var name=new MaterializationAuthorityClient.Name(requests.readUTF(),requests.readUTF(),requests.readUTF());
        String execution=requests.readUTF();
        var generation=java.util.UUID.fromString(requests.readUTF());
        var prior=java.util.Optional.<MaterializationAuthorityClient.PinState>empty();
        if(requests.readBoolean()){
            var wire=org.pangrova.protocol.meta.v1.MaterializationPinStateObservation.parseDelimitedFrom(requests);
            if(wire==null)throw new IOException("Missing exact original prior reader pin");
            prior=java.util.Optional.of(MaterializationAuthorityClient.decodePinOriginal(wire));
        }
        try(var client=new MetaClient(coordinator)){
            var limit=Duration.ofSeconds(20);
            var end=MetaCallDeadline.absoluteAfter(limit);
            var budget=MetaCallDeadline.start(end,limit);
            var membership=client.sourceCatalogAuthority(source).readTenantMembership(principal,OptionalLong.empty(),end,budget);
            if(!(membership instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                    ||!tenant.equals(active.tenant()))throw new IOException("Missing current materialization tenant");
            var scope=new MaterializationAuthorityClient.Scope(tenant,principal,active.authorizationRevision(),0);
            var original=client.materializationAuthority(source).pinState(scope,name,execution,generation,prior,end,budget);
            active.requireLive();budget.requireLive();original.wire().writeDelimitedTo(replies);
        }
    }

    private void publication() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing publication Coordinator");
        String principal = requests.readUTF();
        String tenant = requests.readUTF();
        var name = new MaterializationAuthorityClient.Name(requests.readUTF(), requests.readUTF(), requests.readUTF());
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var membership = client.sourceCatalogAuthority(source).readTenantMembership(principal,
                    OptionalLong.empty(), end, budget);
            if (!(membership instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                    || !tenant.equals(active.tenant())) throw new IOException("Missing publication tenant");
            var scope = new MaterializationAuthorityClient.Scope(tenant, principal, active.authorizationRevision(), 0);
            var result = client.materializationAuthority(source).publications(scope, Optional.empty(), end, budget);
            if (!(result instanceof MaterializationAuthorityClient.Observation view)) {
                throw new IOException("Materialization directory unavailable");
            }
            var row = view.declarations().stream().filter(d -> d.name().equals(name)).findFirst();
            var published = view.heads().stream().filter(h -> h.name().equals(name)).findFirst();
            active.requireLive();
            if (row.isEmpty()) {
                if (published.isPresent()) throw new IOException("Orphan publication");
                replies.writeBoolean(false);
                return;
            }
            var declaration = row.orElseThrow();
            var generation = declaration.active().map(MaterializationAuthorityClient.ActiveGeneration::id);
            if (published.isPresent()) throw new IOException("Conflicting publication identity");
            budget.requireLive();
            replies.writeBoolean(true);
            replies.writeUTF(declaration.incarnation().toString());
            replies.writeLong(declaration.epoch());
            replies.writeBoolean(declaration.suspended());
            replies.writeLong(view.revision());
            replies.writeUTF(generation.map(java.util.UUID::toString).orElse(""));
            replies.writeUTF(declaration.digest());
            if (declaration.active().isPresent()) {
                var selected = declaration.active().orElseThrow();
                replies.writeUTF(selected.commitFingerprint());
                replies.writeUTF(selected.physicalTableUuid().toString());
                replies.writeUTF(selected.metadataLocationSha256());
                replies.writeLong(selected.revision());
                replies.writeUTF(selected.publishedAt().toString());
                replies.writeInt(declaration.sources().size());
                for (int i = 0; i < declaration.sources().size(); i++) {
                    var input = declaration.sources().get(i);
                    replies.writeUTF(input.name().catalog());
                    replies.writeUTF(input.name().schema());
                    replies.writeUTF(input.name().table());
                    replies.writeBoolean(input.logical());
                    replies.writeUTF((input.logical()?input.logicalIncarnation():input.tableUuid()).toString());
                    replies.writeLong(selected.sourceHeadRevisions().get(i));
                }
            }
        }
    }

    private void eventHead() throws IOException {
        var id = coordinatorIds.get(requests.readUTF());
        if (id == null) throw new IOException("Missing event Coordinator");
        String principal = requests.readUTF();
        String tenant = requests.readUTF();
        String catalog = requests.readUTF();
        String schema = requests.readUTF();
        String table = requests.readUTF();
        try (var client = new MetaClient(coordinators.get(id.getCoordinatorId()))) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var enrollment = client.coordinatorMembershipClient(coordinatorRegistry, id).readEnrollment(end, budget);
            if (!enrollment.hasEnrollment()) throw new IOException("Missing event enrollment");
            var member = enrollment.getEnrollment();
            var actor = new SourceCoordinatorActor(member.getCertificateSha256().toByteArray(),
                    member.getEnrollmentRevision(), id.getCoordinatorId(), id.getIncarnation());
            var acl = client.sourceCatalogAuthority(source).readCatalogAcl(tenant, principal, Optional.of(
                    new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table)),
                    OptionalLong.empty(), end, budget);
            if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                    || !current.observation().authorized()) throw new IOException("Unauthorized event catalog");
            var deployment = current.observation().findCatalog(catalog).orElseThrow();
            var request = org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest.newBuilder()
                    .setTenant(tenant).setPrincipal(principal).setCatalog(catalog).setSchema(schema).setTable(table)
                    .setCatalogIncarnation(deployment.incarnation()).setCatalogRevision(deployment.revision())
                    .setResolveAuthorizationRevision(current.observation().authorizationRevision()).build();
            var observation = client.streamDefinitions(source).eventPostings()
                    .read(new RealtimeEventPostingClient.Call(actor, end, budget), request);
            current.requireLive();
            observation.writeDelimitedTo(replies);
        }
    }

    private void stream() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing stream Coordinator");
        String principal = requests.readUTF();
        String tenant = requests.readUTF();
        String name = requests.readUTF();
        String through = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var selection = client.sourceCatalogAuthority(source).readTenantMembership(principal,
                    OptionalLong.empty(), end, budget);
            if (!(selection instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)
                    || !active.tenant().equals(tenant)) {
                throw new IOException("Stream tenant is not the selected membership");
            }
            var scope = new StreamDefinitionClient.Scope(tenant, principal, active.authorizationRevision());
            var streams = client.streamDefinitions(source);
            var selected = streams.read(scope, Optional.of(name), end, budget);
            if (selected.isEmpty()) {
                active.requireLive();
                replies.writeBoolean(false);
                return;
            }
            if (selected.size() != 1 || !selected.get(0).name().equals(name)) {
                throw new IOException("Unexpected stream selection");
            }
            var definition = selected.get(0);
            org.pangrova.protocol.meta.v1.StreamCommitPage page = null;
            if (!through.isEmpty()) {
                var exact = streams.readEvent(scope, through, end, budget).orElseThrow();
                if (!definition.equals(exact.definition())) throw new IOException("Event stream changed");
                page = exact.page();
            } else if (definition.progress().isPresent()) {
                page = streams.readCommits(scope, definition, Optional.empty(), 0, end, budget);
            }
            active.requireLive();
            replies.writeBoolean(true);
            replies.writeUTF(definition.checkpoint().toString());
            replies.writeLong(definition.epoch());
            replies.writeBoolean(definition.suspended());
            replies.writeUTF(definition.table().catalog());
            replies.writeUTF(definition.table().schema());
            replies.writeUTF(definition.table().table());
            replies.writeBoolean(definition.enrollment().isPresent());
            if (definition.enrollment().isPresent()) definition.enrollment().orElseThrow().writeDelimitedTo(replies);
            replies.writeBoolean(page != null);
            if (page != null) {
                definition.progress().orElseThrow().writeDelimitedTo(replies);
                page.writeDelimitedTo(replies);
            }
        }
    }

    private void paimon() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing Paimon Coordinator");
        var actor = requests.readUTF();
        var tenant = requests.readUTF();
        var catalog = requests.readUTF();
        var incarnation = requests.readUTF();
        var revision = requests.readLong();
        var schema = requests.readUTF();
        var table = requests.readUTF();
        long snapshot = requests.readLong();
        var privateOwner=requests.readUTF();
        if (snapshot < 0 || !privateOwner.isEmpty() && snapshot!=1) throw new IOException("Invalid snapshot");
        try (var client = new MetaClient(coordinator)) {
            var budget = Duration.ofSeconds(15);
            var end = MetaCallDeadline.absoluteAfter(budget);
            var workflow = MetaCallDeadline.start(end, budget);
            var authority = client.paimonCatalog(source);
            PaimonCatalogClient.Schema row;
            boolean historical;
            if(!privateOwner.isEmpty()) {
                org.pangrova.common.connector.SnapshotPinTags.requireTrainingDatasetOwnerId(privateOwner);
                try {
                    row=authority.privateDataset(tenant,actor,catalog,incarnation,revision,schema,table,snapshot,privateOwner,end,workflow);
                } catch(SecurityException refusal) {
                    replies.writeBoolean(false);
                    return;
                }
                historical=true;
            } else {
                var visible=authority.read(tenant,actor,catalog,incarnation,revision,schema,table,
                        PaimonCatalogClient.SchemaPurpose.DESCRIBE,end,workflow);
                historical=snapshot>0 && visible.parentSnapshot()!=snapshot;
                row=historical?authority.dataset(tenant,actor,catalog,incarnation,revision,schema,table,snapshot,end,workflow):visible;
            }
            var original=row.published().map(head->!privateOwner.isEmpty()?authority.privateDatasetOriginal(row,privateOwner,end,workflow)
                    :historical?authority.datasetOriginal(row,end,workflow):authority.retained(row,end,workflow));
            workflow.requireLive();
            if (!privateOwner.isEmpty()) replies.writeBoolean(true);
            replies.writeUTF(row.uuid().toString());
            replies.writeUTF(row.root());
            replies.writeUTF(row.storageNamespaceSha256());
            replies.writeUTF(row.reference().toString());
            replies.writeLong(row.schemaId());
            replies.writeUTF(row.fingerprint());
            replies.writeUTF(row.schemaSha256());
            replies.writeInt(row.schemaJson().length);
            replies.write(row.schemaJson());
            replies.writeBoolean(original.isPresent());
            if (original.isEmpty()) return;
            var head = row.published().orElseThrow();
            var proposal = original.get().proposal();
            replies.writeLong(head.snapshot());
            replies.writeUTF(head.reference().toString());
            replies.writeUTF(head.parent().toString());
            replies.writeUTF(head.fingerprint());
            replies.writeUTF(head.requestDigest());
            replies.writeUTF(head.membership());
            replies.writeBoolean(head.compact());
            replies.writeInt(head.requestSize());
            replies.write(proposal.requestWire());
            replies.writeInt(head.members());
            for (var member : original.get().members()) {
                replies.writeUTF(member.uri());
                replies.writeUTF(member.version());
                replies.writeLong(member.bytes());
                replies.writeUTF(member.sha256());
            }
        }
    }

    private void catalog(boolean modelGrants) throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing registered Coordinator");
        String principal = requests.readUTF();
        String tenant = requests.readUTF();
        String name = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var target = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, name, null, null);
            var result = client.sourceCatalogAuthority(source).readCatalogAcl(tenant, principal,
                    Optional.of(target), OptionalLong.empty(), end, MetaCallDeadline.start(end, limit));
            if (!(result instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                    || !current.observation().authorized()) {
                throw new IOException("No authorized catalog deployment for " + name);
            }
            if (modelGrants) {
                var grants = current.observation().grants().roles().stream()
                        .filter(row -> row.role().equals("spec_process_operator")).findFirst().orElseThrow()
                        .grants().stream().filter(grant -> grant.objectType().equals("MODEL")).toList();
                current.requireLive();
                replies.writeInt(grants.size());
                for (var grant : grants) {
                    replies.writeUTF(grant.catalog());
                    replies.writeUTF(grant.privilege());
                    replies.writeBoolean(grant.withGrantOption());
                }
                return;
            }
            var selected = current.observation().findCatalog(name).orElseThrow();
            current.requireLive();
            replies.writeUTF(selected.provider());
            replies.writeUTF(selected.incarnation());
            replies.writeLong(selected.revision());
        }
    }

    private void shuffle() throws IOException {
        String name = requests.readUTF();
        String id = requests.readUTF();
        var deployment = deployments.get(name);
        var identity = coordinatorIds.get(name);
        if (deployment == null || identity == null) throw new IOException("Missing enrolled shuffle reader");
        try (var reader = new MetaClient(deployment.coordinator())) {
            var budget = Duration.ofSeconds(10);
            var end = MetaCallDeadline.absoluteAfter(budget);
            var workflow = MetaCallDeadline.start(end, budget);
            var observed = reader.coordinatorMembershipClient(coordinatorRegistry, identity).readEnrollment(end);
            var enrolled = observed.getEnrollment();
            var grant = reader.readCurrentExecutionAnchor(execution, id, end, OptionalLong.empty());
            if (!enrolled.hasMemberFence() || !enrolled.getMemberFence().getIdentity().equals(identity)
                    || grant.isEmpty() || !name.equals(grant.get().ownerId())
                    || !identity.getIncarnation().equals(grant.get().ownerIncarnation())) {
                replies.writeBoolean(false);
                return;
            }
            var route = reader.resolveScopeRoute(deployment.root(),
                    com.google.protobuf.ByteString.copyFromUtf8("system/shuffle-custody/v1"), end);
            var custody = SelectedMetaScope.bind(reader, MetaWireCodec.encodeRoute(route));
            var owners = SelectedMetaScope.bind(reader, MetaWireCodec.encodeRoute(execution));
            var proof = custody.shuffleProof(owners, grant.get(), enrolled.getEnrollmentRevision(), end, workflow);
            var frame = proof.empty() ? org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence.getDefaultInstance()
                    : proof.evidence();
            workflow.requireLive();
            replies.writeBoolean(true);
            replies.writeLong(grant.get().fencingToken());
            replies.writeUTF(proof.event().toString());
            frame.writeDelimitedTo(replies);
        }
    }

    private void history(boolean write) throws IOException {
        history(write, false);
    }

    private void history(boolean write, boolean progress) throws IOException {
        var deployment = deployments.get(requests.readUTF());
        if (deployment == null) throw new IOException("Missing enrolled query reader");
        var subject = new SourceIssuerIntentCodec.Owner(requests.readUTF(), requests.readUTF());
        String id = requests.readUTF();
        boolean audit = requests.readBoolean();
        try (var issuer = deployment.connect(deployment.issuer());
                var provider = deployment.connect(deployment.provider())) {
            var budget = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(budget);
            var workflow = MetaCallDeadline.start(end, budget);
            var session = issuer.sourceIssuerAuthority(source);
            var journal = issuer.queryJournalAuthority(execution);
            var storage = provider.queryJournalAuthority(execution);
            var actor = session.currentIssuerActor(end, workflow);
            var objectReader = storage.currentProviderActor(end, workflow);
            var selected = audit
                    ? journal.readTerminalAudit(session, subject, id, actor, storage, objectReader, end, workflow)
                    : journal.readQueryHistory(session, subject, id, actor, storage, objectReader, end, workflow);
            if (!(selected instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted)) {
                replies.writeBoolean(false);
                replies.writeUTF(write && selected instanceof QueryJournalAuthorityClient.RetainedCondition condition
                        ? condition.condition().name() : selected.getClass().getSimpleName());
                return;
            }
            var result = storage.redeemAcceptedFrame(accepted, objectReader, end, workflow);
            if (!(result instanceof QueryJournalAuthorityClient.VerifiedAcceptedFrame frame)) {
                replies.writeBoolean(false);
                replies.writeUTF(result.getClass().getSimpleName());
                return;
            }
            var record = accepted.record();
            var owner = record.owner();
            if (!owner.queryId().equals(id) || !record.subject().equals(subject) || !record.equals(frame.record())) {
                throw new IOException("Unexpected query journal identity");
            }
            if (progress) {
                if (audit) throw new IOException("Write progress requires an original query ID");
                var original = accepted.originalWriteProgress(workflow)
                        .orElseThrow(() -> new IOException("Original managed-write custody is unavailable"));
                var retired = accepted.executionRetired(workflow);
                frame.requireLive(workflow);
                replies.writeBoolean(true);
                replies.writeUTF(id);
                replies.writeInt(original.getPhaseValue());
                replies.writeUTF(java.util.HexFormat.of().formatHex(original.getOriginalCommitFingerprint().toByteArray()));
                replies.writeByte(retired.map(value -> value ? 1 : 0).orElse(-1));
                replies.writeUTF(record.terminal().map(event -> java.util.Arrays.stream(
                        QueryJournalIntentCodec.TerminalState.values())
                        .filter(candidate -> candidate.tag() == event.state()).findFirst().orElseThrow().name())
                        .orElse("QUEUED"));
                replies.writeLong(accepted.appliedRevision(workflow));
                return;
            }
            if (write) {
                var committed = frame.committedWriteOriginals(workflow);
                if (audit || record.terminal().isEmpty() || committed.isEmpty()) {
                    replies.writeBoolean(false);
                    replies.writeUTF("NO_COMMITTED_TERMINAL_RECEIPT");
                    return;
                }
                var originals = committed.orElseThrow();
                var policy = frame.observation().getProviderPolicy();
                var original = originals.redo();
                var ref = original.reference();
                var version = ref.revision();
                var scope = java.util.HexFormat.of().formatHex(policy.getProviderScopeSha256().toByteArray());
                QueryJournalIntentCodec.providerTarget(policy.getExactKeyPrefix(), scope, version.provider(), id,
                        original.eventId(), ref).requireMatches(ref, policy.getMaximumEventBytes());
                storage.requireProviderActor(objectReader, workflow);
                frame.requireLive(workflow);
                replies.writeBoolean(true);
                replies.writeUTF(id);
                replies.writeUTF(owner.coordinatorId());
                replies.writeUTF(owner.coordinatorIncarnation());
                replies.writeLong(owner.originalFence());
                replies.writeUTF(originals.receipt().commitFingerprint());
                var head = originals.receipt().committedSourceHead();
                replies.writeInt(head.sourceKind().getNumber());
                replies.writeUTF(head.table().toString());
                replies.writeLong(head.expectedRevision());
                replies.writeLong(head.committedRevision());
                replies.writeInt(original.canonicalEvent().size());
                original.canonicalEvent().writeTo(replies);
                replies.writeUTF(version.provider().name());
                replies.writeUTF(version.scopeSha256());
                replies.writeUTF(version.objectKey());
                replies.writeUTF(version.versionId());
                replies.writeLong(version.sizeBytes());
                replies.writeUTF(ref.contentSha256());
                replies.writeLong(frame.remainingNanos(workflow));
                replies.flush();
                if (!requests.readBoolean()) return;
                storage.requireProviderActor(objectReader, workflow);
                frame.requireLive(workflow);
                replies.writeBoolean(true);
                return;
            }
            var retired = accepted.executionRetired(workflow);
            frame.requireLive(workflow);
            replies.writeBoolean(true);
            replies.writeUTF(owner.queryId());
            replies.writeUTF(owner.coordinatorId());
            replies.writeUTF(owner.coordinatorIncarnation());
            replies.writeLong(owner.originalFence());
            replies.writeUTF(record.accepted().eventId().toString());
            replies.writeLong(record.accepted().timestampMillis());
            replies.writeUTF(record.originalKeySha256());
            replies.writeUTF(record.originalScopedRequestSha256());
            replies.writeBoolean(record.explicitKey());
            replies.writeByte(retired.map(value -> value ? 1 : 0).orElse(-1));
            var terminal = record.terminal();
            replies.writeUTF(terminal.map(event -> java.util.Arrays.stream(QueryJournalIntentCodec.TerminalState.values())
                    .filter(candidate -> candidate.tag() == event.state()).findFirst().orElseThrow().name())
                    .orElse("QUEUED"));
            replies.writeLong(terminal.map(QueryJournalAcceptedRecordCodec.TerminalEvent::timestampMillis).orElse(-1L));
        }
    }

    private void securityEvents() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing enrolled audit reader");
        var principal = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var budget = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(budget);
            var rows = client.securityAudit(source).list(new SecurityAuditClient.Filter(principal, null,
                    null, null, 256), end, MetaCallDeadline.start(end, budget));
            replies.writeInt(rows.size());
            for (var row : rows) {
                replies.writeUTF(row.id());
                replies.writeUTF(row.type());
                replies.writeLong(row.at().toEpochMilli());
                replies.writeInt(row.body().size());
                row.body().writeTo(replies);
            }
        }
    }

    private void usage() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing registered Coordinator");
        var principal = requests.readUTF();
        var tenant = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var result = client.sourceCatalogAuthority(source).readTenantExecutionCount(principal, tenant,
                    OptionalLong.empty(), end, MetaCallDeadline.start(end, limit));
            if (!(result instanceof SourceCatalogAuthorityClient.ActiveTenantMembership active)) {
                throw new IOException("Tenant execution occupancy unavailable");
            }
            replies.writeInt(Math.toIntExact(active.activeExecutionCount().orElseThrow()));
        }
    }

    void coordinator(String name, LiveQueryHostScenario.Deployment deployment) throws IOException {
        settings(LiveQueryAuthority.describe(deployment));
        var id = CoordinatorProcessIdentity.parseDelimitedFrom(requests);
        if (id == null || !id.getCoordinatorId().equals(name)) throw new IOException("Coordinator identity changed");
        deployment.enroll().accept(id);
        coordinatorIds.put(name, id);
        coordinators.put(name, deployment.coordinator());
        deployments.put(name, deployment);
        replies.writeBoolean(true);
    }

    void worker(String name, LiveQueryHostScenario.WorkerDeployment deployment) throws IOException {
        var tls = deployment.worker();
        var settings = LiveQueryAuthority.endpoint(tls, deployment.root());
        settings.put("meta.client.worker.certificate-chain", tls.certificateChain().toString());
        settings.put("meta.client.worker.private-key", tls.privateKey().toString());
        settings.put("meta.client.worker.enrollment-ready-directory", deployment.directory().toString());
        settings(settings);
        var id = WorkerProcessIdentity.parseDelimitedFrom(requests);
        if (id == null || !id.getWorkerId().equals(name)) throw new IOException("Worker identity changed");
        deployment.enroll().accept(id);
        workers.put(name, id);
        workerRegistry = deployment.registry();
        replies.writeBoolean(true);
    }

    private void settings(Map<String, String> values) throws IOException {
        replies.writeInt(values.size());
        for (var entry : values.entrySet()) {
            replies.writeUTF(entry.getKey());
            replies.writeUTF(entry.getValue());
        }
        replies.flush();
    }

    /** Sends only the original retained Dataset row after a positive physical selection on its ACL cut. */
    private void datasetPhysicalOriginal(boolean lance) throws IOException {
        var coordinatorId = requests.readUTF();
        var coordinator = coordinators.get(coordinatorId);
        if (coordinator == null) throw new IOException("Missing enrolled Dataset observer");
        String principal = requests.readUTF(), tenant = requests.readUTF();
        var key = new TrainingDatasetClient.Key(tenant, requests.readUTF(), requests.readUTF(), requests.readUTF(),
                requests.readLong());
        String catalog = requests.readUTF(), schema = requests.readUTF(), table = requests.readUTF();
        String sourceId = catalog + "." + schema + "." + table;
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var auth = client.sourceCatalogAuthority(source);
            var membership = auth.readTenantMembership(principal, OptionalLong.empty(), end, budget);
            if (!(membership instanceof SourceCatalogAuthorityClient.ActiveTenantMembership member)
                    || !tenant.equals(member.tenant())) throw new IOException("Wrong physical Dataset tenant");
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
            var acl = auth.readCatalogAcl(tenant, principal, Optional.of(check),
                    OptionalLong.of(member.authorizationRevision()), end, budget);
            if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                    || !current.observation().authorized() || current.observation().findCatalog(catalog).isEmpty()) {
                throw new IOException("Physical Dataset source access denied");
            }
            var observed = client.sourcePublicationAuthority(source).trainingDatasets().findPhysical(key, end, budget)
                    .orElseThrow(() -> new IOException("Original physical Dataset not selected"));
            var row = observed.row();
            if (!observed.physicalReadAuthorized() || observed.retired() || observed.revision() <= 0
                    || observed.authorizationRevision() != member.authorizationRevision()
                    || !row.key().equals(key) || !row.principal().equals(principal)
                    || row.holds().stream().noneMatch(hold -> hold.phase() == TrainingDatasetClient.Phase.PINNED
                            && sourceId.equals(hold.source()))) {
                throw new IOException("Physical Dataset owner, hold or authorization changed");
            }
            if (lance) {
                var identity = coordinatorIds.get(coordinatorId);
                if (identity == null) throw new IOException("Missing original Dataset Coordinator");
                var enrollment = client.coordinatorMembershipClient(coordinatorRegistry, identity).readEnrollment(end, budget);
                if (!enrollment.hasEnrollment() || !enrollment.getEnrollment().hasMemberFence()
                        || !enrollment.getEnrollment().getMemberFence().getIdentity().equals(identity))
                    throw new IOException("Dataset Coordinator has no live original fence");
                var enrolled = enrollment.getEnrollment();
                var actor = new SourceCoordinatorActor(enrolled.getCertificateSha256().toByteArray(),
                        enrolled.getEnrollmentRevision(), identity.getCoordinatorId(), identity.getIncarnation());
                var deployment = current.observation().findCatalog(catalog).orElseThrow();
                var name = new LanceDeclarationClient.Name(tenant, principal, member.authorizationRevision(), catalog,
                        deployment.incarnation(), deployment.revision(), schema, table);
                var sources = client.sourcePublicationAuthority(source).lanceDeclarations();
                var live = sources.read(actor, name, end, budget);
                var historical = sources.datasetMembers(actor, name, live, observed, end, budget);
                var head = historical.head();
                var parent = head.parent().orElseThrow();
                member.requireLive(); current.requireLive(); budget.requireLive();
                replies.writeUTF(head.uuid().toString()); replies.writeUTF(head.physicalId());
                replies.writeUTF(deployment.incarnation()); replies.writeLong(deployment.revision());
                replies.writeLong(head.version()); replies.writeUTF(head.uri()); replies.writeUTF(head.storageScope());
                replies.writeLong(head.generation()); replies.writeLong(head.rows());
                replies.writeUTF(java.util.HexFormat.of().formatHex(head.schema().toByteArray()));
                replies.writeUTF(parent.fingerprint()); exact(parent.manifest());
                replies.writeInt(historical.data().size());
                for (var value : historical.data()) exact(value);
                return;
            }
            byte[] bytes = row.canonical();
            member.requireLive();
            current.requireLive();
            replies.writeLong(observed.revision());
            replies.writeLong(observed.authorizationRevision());
            replies.writeInt(bytes.length);
            replies.write(bytes);
        }
    }

    // Return the selected publication's own source hold, never a count across other tenants.
    private void datasetEvidence() throws IOException {
        var coordinator = coordinators.get(requests.readUTF());
        if (coordinator == null) throw new IOException("Missing Dataset coordinator");
        var principal = requests.readUTF();
        var tenant = requests.readUTF();
        var key = new TrainingDatasetClient.Key(tenant, requests.readUTF(), requests.readUTF(), requests.readUTF(),
                requests.readLong());
        var catalog = requests.readUTF();
        var schema = requests.readUTF();
        var table = requests.readUTF();
        var sourceId = catalog + "." + schema + "." + table;
        var readId = requests.readUTF();
        try (var client = new MetaClient(coordinator)) {
            var limit = Duration.ofSeconds(5);
            var end = MetaCallDeadline.absoluteAfter(limit);
            var budget = MetaCallDeadline.start(end, limit);
            var auth = client.sourceCatalogAuthority(source);
            var selection = auth.readTenantMembership(principal, OptionalLong.empty(), end, budget);
            if (!(selection instanceof SourceCatalogAuthorityClient.ActiveTenantMembership member)
                    || !tenant.equals(member.tenant())) throw new IOException("Wrong Dataset tenant");
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
            var acl = auth.readCatalogAcl(tenant, principal, Optional.of(check),
                    OptionalLong.of(member.authorizationRevision()), end, budget);
            if (!(acl instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl current)
                    || !current.observation().authorized() || current.observation().findCatalog(catalog).isEmpty()) {
                throw new IOException("Dataset source access denied");
            }
            var authority = client.sourcePublicationAuthority(source).trainingDatasets();
            var observed = authority.find(key, end, budget).orElseThrow();
            var row = observed.row();
            if (!principal.equals(row.principal()) || !row.key().equals(key)
                    || observed.authorizationRevision() != member.authorizationRevision()) {
                throw new IOException("Dataset publication changed ownership or authorization");
            }
            var hold = row.holds().stream().filter(item -> item.source().equals(sourceId)).findFirst().orElseThrow();
            if (hold.paimon().isPresent() && row.control().stage() != 6) {
                var pin = hold.paimon().orElseThrow();
                var inverse = authority.paimonOwner(pin.owner(), end, budget).orElseThrow();
                if (!observed.row().equals(inverse.row()) || observed.revision() != inverse.revision()
                        || inverse.authorizationRevision() != observed.authorizationRevision()) {
                    throw new IOException("Paimon source owner no longer resolves to the same Dataset revision");
                }
            }
            boolean drained = false;
            if (!readId.isEmpty()) {
                var lease = row.control().reads().stream().filter(read -> read.id().equals(readId)
                        && read.principal().equals(principal)).findFirst().orElseThrow();
                var exact = authority.findRead(readId, end, budget).orElseThrow();
                drained = exact.retired() && lease.status() == 3 && exact.revision() == observed.revision()
                        && exact.authorizationRevision() == observed.authorizationRevision() && row.equals(exact.row());
            }
            member.requireLive();
            current.requireLive();
            replies.writeInt(row.control().stage());
            replies.writeUTF(hold.phase().name());
            replies.writeUTF(java.util.HexFormat.of().formatHex(hold.identity().toByteArray()));
            replies.writeInt(row.control().reads().size());
            replies.writeBoolean(drained);
            replies.writeBoolean(hold.paimon().isPresent());
            if (hold.paimon().isPresent()) {
                var pin = hold.paimon().orElseThrow();
                replies.writeUTF(pin.owner());
                replies.writeUTF(pin.table().toString());
                replies.writeLong(pin.snapshot());
                replies.writeUTF(pin.reference().toString());
                replies.writeUTF(java.util.HexFormat.of().formatHex(pin.fingerprint().toByteArray()));
            }
        }
    }
}
