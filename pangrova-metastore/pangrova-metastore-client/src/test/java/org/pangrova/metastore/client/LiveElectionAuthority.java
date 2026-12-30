package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** Enroll three independent Coordinator certificates on the same isolated Rust authority. */
public final class LiveElectionAuthority {
    private LiveElectionAuthority() {}

    public static void main(String[] args) throws Exception {
        var output = new DataOutputStream(System.out);
        System.setOut(System.err);
        var peers = new LiveQueryHostScenario.Recovery<Void>((one, two, three) -> {
            int index = 0;
            for (var deployment : List.of(one, two, three)) {
                String id = "coordinator-" + ++index;
                String incarnation = index == 1 && args.length == 3 ? args[1] : "incarnation-" + index;
                deployment.enroll().accept(CoordinatorProcessIdentity.newBuilder().setCoordinatorId(id)
                        .setIncarnation(incarnation).build());
                output.writeUTF(id);
                output.writeUTF(incarnation);
                deployment.writeFixture(output);
            }
            if (System.in.read() != -1) throw new IOException("Unexpected election fixture command");
        }, 8, false);
        var scenario = new LiveQueryHostScenario<>(args.length == 3 ? args[2] : "0b".repeat(32), "0c".repeat(32), "29".repeat(32),
                "fixture/query-journal", false, false, false, Optional.empty(), peers);
        RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
    }
}
