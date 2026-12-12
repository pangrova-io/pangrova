package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.PaimonTaskReadAccess;

import java.nio.file.Path;

/** Test-only composition of the installed private Paimon SDK and the original issued Worker authority. */
public final class PaimonIssuedWorkerFixture {
    private PaimonIssuedWorkerFixture() {}

    public static WorkerCatalogRuntime discover(String coordinatorUrl, String internalAuthSecret,
            ClassLoader host, Path plugins, PaimonTaskReadAccess authority, Path drafts, long spoolLimit) {
        return WorkerCatalogRuntime.qualifyScopedIssuedPaimon(coordinatorUrl, internalAuthSecret,
                host, plugins, authority, drafts, spoolLimit);
    }
}
