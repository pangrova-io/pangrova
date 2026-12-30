package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.testing.integration.e2e.speculation.PaimonPrivateFixtureIdentity;

import java.io.DataInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Test-only control over original pre-enrolled submissions through an explicit role. No HTTP service or public SQL switch. */
public final class PrivatePaimonProcessMain {
    public static final String DIRECTORY="pangrova.test.paimon-private-producer";
    private PrivatePaimonProcessMain() {}
    public static void main(String[] args) throws Exception {
        var dir=Path.of(System.getProperty(DIRECTORY)).toRealPath();
        if (!Files.getPosixFilePermissions(dir).equals(PosixFilePermissions.fromString("rwx------"))) {
            throw new IllegalStateException("Private original submissions need an isolated owner directory");
        }
        org.pangrova.testing.integration.e2e.speculation.PrivatePaimonPublicationEvidence.install(dir);
        PangrovaCoordinatorMain.launch(args, host -> {
            var thread=new Thread(()->run(host,dir), "original-private-paimon-fixture");
            thread.setDaemon(true); thread.start();
        });
    }

    private static void run(CoordinatorBootstrap host, Path dir) {
        for (var op:java.util.List.of("create","insert","dataset","later-insert","surviving-dataset")) {
            var input=dir.resolve(op+".request");
            try {
                // Once a previous coordinator submitted an original it must not be issued again.
                // A durable result is only a local qualification observation, never an admission token.
                var previous=dir.resolve(op+".result");
                if (Files.exists(previous)) {
                    if (Files.isSymbolicLink(input) || !Files.isRegularFile(input) || Files.isSymbolicLink(previous)
                            || !Files.isRegularFile(previous) || Files.size(previous)>64) return;
                    var result=Files.readString(previous);
                    if (!result.startsWith("FINISHED ") || !UUID.fromString(result.substring(9)).toString().equals(result.substring(9))) return;
                    continue;
                }
                long cutoff=System.nanoTime()+TimeUnit.MINUTES.toNanos(5);
                while(!Files.isRegularFile(input)) {
                    if(System.nanoTime()>=cutoff) return;
                    Thread.sleep(10);
                }
                if(Files.isSymbolicLink(input) || Files.size(input)>32768) throw new IllegalStateException("Invalid request bound");
                String id;
                try (var data=new DataInputStream(Files.newInputStream(input)); var password=PaimonPrivateFixtureIdentity.login()) {
                    var revision=new SqlSessionState.Selection(UUID.fromString(data.readUTF()),data.readLong());
                    var tenant=data.readUTF(); var actor=data.readUTF(); var writer=data.readUTF(); var sql=data.readUTF();
                    if (data.read()!=-1 || revision.revision()!=0 || tenant.isBlank() || sql.isBlank()
                            || op.equals("create")!=writer.isEmpty()) throw new IllegalArgumentException("Invalid original submission");
                    var proof=host.originalAuthentication().authenticateForeground(password).proof().orElseThrow();
                    if (!proof.identity().principal().equals(actor)) throw new SecurityException("Private LDAP actor changed");
                    var session=new QuerySession(UUID.randomUUID().toString(),Map.of(),proof.identity(),tenant,Optional.empty(),
                            new OtelExecutionTraceContextFactory().capture(),new QuerySession.SourceSelection(Map.of(),Map.of(),Map.of()),
                            Map.of(),false,OptionalLong.empty(),Optional.empty(),Optional.empty(),Optional.empty());
                    var owner=host.queryOwnerEndpoint(host.getHttpPort());
                    var manager=host.getQueryManager(); var source=host.runningQuery().paimonPrivateCreation();
                    var result=switch(op) {
                        case "create" -> source.submit(manager,owner,session,revision,proof,sql);
                        case "insert", "later-insert" -> source.submitEnrolledInsert(manager,owner,session,revision,proof,sql,UUID.fromString(writer));
                        case "dataset", "surviving-dataset" -> source.submitFirstDataset(manager,owner,session,revision,proof,sql,UUID.fromString(writer));
                        default -> throw new IllegalArgumentException("Unexpected original issuer");
                    };
                    id=result.toCompletableFuture().get(45,TimeUnit.SECONDS).queryId();
                    if(!writer.isEmpty() && !id.equals(writer)) throw new SecurityException("Different original private INSERT");
                    var state=manager.getStateMachine(id);
                    if(state==null || state.terminalStateReady().get(60,TimeUnit.SECONDS)!=QueryState.FINISHED) {
                        throw new IllegalStateException("Private process submission not finished");
                    }
                }
                outcome(dir,op,"FINISHED "+id);
            } catch(Exception failure) {
                try { outcome(dir,op,"FAILED "+failure.getClass().getSimpleName()); } catch(java.io.IOException ignored) { }
                return;
            }
        }
    }

    private static void outcome(Path dir,String op,String text) throws java.io.IOException {
        var tmp=Files.createTempFile(dir,"result-",".tmp");
        Files.writeString(tmp,text);
        Files.move(tmp,dir.resolve(op+".result"),StandardCopyOption.ATOMIC_MOVE);
    }
}
