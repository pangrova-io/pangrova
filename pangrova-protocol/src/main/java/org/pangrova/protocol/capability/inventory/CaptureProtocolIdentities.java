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
 * Refreshes the protocol identities of one recorded Native capability capture to this checkout.
 *
 * <p>A capture is the evidence of which capabilities, artifact formats and function contracts the
 * Native runtime advertised, and those entries are never rewritten here. Only the identities that
 * Native itself derives from the shared protocol sources are refreshed: the canonical descriptor
 * set, the declaration set of the function contracts and the generated execution selection, plus
 * the manifest commitment that covers them. Native recomputes all three at startup, so a capture
 * recorded against an older protocol source tree carries stale identity bytes rather than stale
 * capability evidence. Agreement between the Native artifact and this JVM is enforced by the
 * packaged startup handshake, which is the sole authoritative place for that claim.</p>
 *
 * <p>Never apply this to an inventory received from a live Worker registration: such an inventory
 * must already carry the identities of the artifact that produced it, and refreshing would defeat
 * the fail-closed rejection of a mismatched Worker.</p>
 */
@Internal
public final class CaptureProtocolIdentities {

    private CaptureProtocolIdentities() {}

    /** Returns the capture with its protocol identity fields set to the current descriptor set. */
    public static CapabilityInventory refresh(CapabilityInventory capture) {
        Objects.requireNonNull(capture, "capture");
        ByteString descriptor = ByteString.copyFrom(CanonicalProtocolDescriptors.sha256());
        CapabilityInventory.Builder refreshed = capture.toBuilder();
        refreshed.getProtocolBuilder().setDescriptorSetSha256(descriptor);
        if (capture.hasFunctionCatalog()) {
            FunctionCatalogManifest reidentified = capture.getFunctionCatalog().toBuilder()
                    .setCanonicalDescriptorSha256(descriptor)
                    .setBindingDeclarationSha256(FunctionBindingDeclarations.declarationSha256())
                    .setExecutionSelectionSha256(ByteString.copyFrom(
                            HexFormat.of().parseHex(GeneratedExecutionSelection.CONTRACT_SHA256)))
                    .clearManifestSha256()
                    .build();
            refreshed.setFunctionCatalog(reidentified.toBuilder()
                    .setManifestSha256(FunctionContractHashes.digest(reidentified))
                    .build());
        }
        return refreshed.build();
    }
}
