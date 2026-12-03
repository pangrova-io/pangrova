package org.pangrova.protocol.rest.copy.preparation;

import org.pangrova.protocol.v2.SourcePreparationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

/** Shared private pre-task transport identity; COPY and managed FILE import retain distinct source authority. */
public interface SourcePreparationEnvelope {
    SourcePreparationRequest preparation();
    byte[] canonicalBytes();
    TaskAdmissionSealRequest admissionSeal();
    String nonce();
    Object authorityScope();
}
