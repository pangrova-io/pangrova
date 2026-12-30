package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.catalog.PrivatePaimonWriterSource;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.VerifiedSdkWriteDeployment;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Optional;

/** Local unresolved descriptor for one signed private producer. No transport or secret is opened at startup. */
final class PrivatePaimonWorkerDeployment {
    private PrivatePaimonWorkerDeployment() {}
    static Optional<PrivatePaimonWriterSource> load(String[] args, Optional<VerifiedSdkWriteDeployment> release)
            throws IOException {
        var path=VerifiedRoleDeployment.argument(args, "--paimon-write-private-source");
        if(path.isEmpty()) return Optional.empty();
        var role=release.orElseThrow(()->new SecurityException("Private Paimon source needs the signed SDK role"));
        final int limit=64*1024;
        try(var input=Files.newInputStream(path.orElseThrow())) {
            byte[] data=input.readNBytes(limit+1);
            if(data.length==0 || data.length>limit) throw new IOException("Invalid private source bound");
            var source=JsonMapperFactory.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .forType(PrivatePaimonWriterSource.class).<PrivatePaimonWriterSource>readValue(data);
            source.requireSigned(role.qualification());
            return Optional.of(source);
        }
    }
}
