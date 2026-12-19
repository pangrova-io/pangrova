package org.pangrova.protocol.capability.inventory;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.descriptor.CanonicalProtocolDescriptors;
import org.pangrova.protocol.function.catalog.FunctionContractHashes;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.function.generated.GeneratedExecutionSelection;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.FunctionCatalogManifest;

import com.google.protobuf.ByteString;

import java.util.HexFormat;
import java.util.Objects;

/**
 * Binds one recorded Native capability capture to the protocol identities compiled in this checkout.
 *
 * <p>A capture is the evidence of which capabilities, artifact formats and function contracts the
 * Native runtime advertised, and those entries are never rewritten here. Only the identities that
 * Native itself derives from the shared protocol sources are refreshed: the canonical descriptor
 * set, the binding declaration set and the generated execution selection, plus the manifest
 * commitment that covers them. Native recomputes all three at startup, so a capture recorded
 * against an older protocol source tree carries stale identity bytes rather than stale capability
 * evidence. Agreement between the Native artifact and this JVM is enforced by the packaged startup
 * handshake, which is the sole authoritative place for that claim.</p>
 *
 * <p>Never apply this to an inventory received from a live Worker registration: such an inventory
 * must already carry the identities of the artifact that produced it, and rebinding would defeat the
 * fail-closed rejection of a mismatched Worker.</p>
 */
@Internal
public final class CapturedCapabilityInventory {

    private CapturedCapabilityInventory() {}

    /** Returns the capture with its protocol identity fields bound to the current descriptor set. */
    public static CapabilityInventory bind(CapabilityInventory capture) {
        Objects.requireNonNull(capture, "capture");
        ByteString descriptor = ByteString.copyFrom(CanonicalProtocolDescriptors.sha256());
        CapabilityInventory.Builder rebound = capture.toBuilder();
        rebound.getProtocolBuilder().setDescriptorSetSha256(descriptor);
        if (capture.hasFunctionCatalog()) {
            FunctionCatalogManifest reidentified = capture.getFunctionCatalog().toBuilder()
                    .setCanonicalDescriptorSha256(descriptor)
                    .setBindingDeclarationSha256(FunctionBindingDeclarations.declarationSha256())
                    .setExecutionSelectionSha256(ByteString.copyFrom(
                            HexFormat.of().parseHex(GeneratedExecutionSelection.CONTRACT_SHA256)))
                    .clearManifestSha256()
                    .build();
            rebound.setFunctionCatalog(reidentified.toBuilder()
                    .setManifestSha256(FunctionContractHashes.digest(reidentified))
                    .build());
        }
        return rebound.build();
    }
}
