package org.pangrova.protocol.catalog;

import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CapabilityInventory;

/** One original private direct-task authority, never an ordinary overlay read grant. */
public interface GeneratedInputWitnessTaskRole {
    String tenant();
    boolean supports(String worker, CapabilityInventory inventory);
    void requireArtifact(ArtifactBinding artifact);
}
