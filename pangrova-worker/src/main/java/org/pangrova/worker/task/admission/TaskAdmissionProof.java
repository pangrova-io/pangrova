package org.pangrova.worker.task.admission;

import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;

import java.time.Instant;
import java.util.Objects;

/** Exact original control epoch and freshness bound returned by a verified task selection. */
@Internal
public record TaskAdmissionProof(long originalControlEpoch, Instant expiresAt, java.util.Optional<Head> writeHead,
        java.util.Optional<MaterializationReaderEvidence> materializationReader,
        java.util.Optional<com.google.protobuf.ByteString> materializationEmptyDeclaration,
        java.util.Optional<com.google.protobuf.ByteString> materializationNativeInput,
        java.util.Optional<com.google.protobuf.ByteString> protectedLance,
        java.util.Optional<com.google.protobuf.ByteString> ordinaryScalar,
        java.util.Optional<com.google.protobuf.ByteString> lanceQuality,
        java.util.Optional<com.google.protobuf.ByteString> shuffleIcebergNativeInput) {
    public TaskAdmissionProof(long epoch,Instant end,java.util.Optional<Head> head,java.util.Optional<MaterializationReaderEvidence> reader,
            java.util.Optional<com.google.protobuf.ByteString> empty,java.util.Optional<com.google.protobuf.ByteString> nativeInput,
            java.util.Optional<com.google.protobuf.ByteString> protectedLance,java.util.Optional<com.google.protobuf.ByteString> ordinaryScalar){
        this(epoch,end,head,reader,empty,nativeInput,protectedLance,ordinaryScalar,java.util.Optional.empty(),java.util.Optional.empty());
    }
    public TaskAdmissionProof(long epoch,Instant end,java.util.Optional<Head> head,java.util.Optional<MaterializationReaderEvidence> reader,
            java.util.Optional<com.google.protobuf.ByteString> empty,java.util.Optional<com.google.protobuf.ByteString> nativeInput,
            java.util.Optional<com.google.protobuf.ByteString> protectedLance){
        this(epoch,end,head,reader,empty,nativeInput,protectedLance,java.util.Optional.empty());
    }
    public TaskAdmissionProof(long originalControlEpoch,Instant expiresAt,java.util.Optional<Head> writeHead,
            java.util.Optional<MaterializationReaderEvidence> materializationReader,
            java.util.Optional<com.google.protobuf.ByteString> materializationEmptyDeclaration,
            java.util.Optional<com.google.protobuf.ByteString> materializationNativeInput){
        this(originalControlEpoch,expiresAt,writeHead,materializationReader,materializationEmptyDeclaration,materializationNativeInput,java.util.Optional.empty());
    }
    public TaskAdmissionProof(long originalControlEpoch,Instant expiresAt,java.util.Optional<Head> writeHead,
            java.util.Optional<MaterializationReaderEvidence> materializationReader,
            java.util.Optional<com.google.protobuf.ByteString> materializationEmptyDeclaration){
        this(originalControlEpoch,expiresAt,writeHead,materializationReader,materializationEmptyDeclaration,java.util.Optional.empty());
    }
    public TaskAdmissionProof(long originalControlEpoch,Instant expiresAt,java.util.Optional<Head> writeHead,
            java.util.Optional<MaterializationReaderEvidence> materializationReader) {
        this(originalControlEpoch,expiresAt,writeHead,materializationReader,java.util.Optional.empty());
    }
    public record MaterializationReaderEvidence(com.google.protobuf.ByteString canonicalMembership,
            com.google.protobuf.ByteString canonicalGeneration) {
        public MaterializationReaderEvidence {
            Objects.requireNonNull(canonicalMembership);
            Objects.requireNonNull(canonicalGeneration);
            if (canonicalMembership.isEmpty() || canonicalGeneration.isEmpty()
                    || canonicalMembership.size() > 64 * 1024 || canonicalGeneration.size() > 64 * 1024) {
                throw new IllegalArgumentException("Invalid original materialization membership proof");
            }
        }
    }

    public TaskAdmissionProof(long originalControlEpoch, Instant expiresAt, java.util.Optional<Head> writeHead) {
        this(originalControlEpoch, expiresAt, writeHead, java.util.Optional.empty());
    }
    public TaskAdmissionProof(long originalControlEpoch, Instant expiresAt) {
        this(originalControlEpoch, expiresAt, java.util.Optional.empty());
    }

    public TaskAdmissionProof {
        Objects.requireNonNull(shuffleIcebergNativeInput, "shuffleIcebergNativeInput");
        if (shuffleIcebergNativeInput.filter(v -> v.isEmpty() || v.size() > 64 * 1024).isPresent()
                || shuffleIcebergNativeInput.isPresent() && (writeHead.isPresent() || materializationReader.isPresent()
                        || materializationEmptyDeclaration.isPresent() || materializationNativeInput.isPresent()
                        || protectedLance.isPresent() || ordinaryScalar.isPresent() || lanceQuality.isPresent())) {
            throw new IllegalArgumentException("Native Shuffle cannot share another admission purpose");
        }
        Objects.requireNonNull(lanceQuality,"lanceQuality");
        if(lanceQuality.filter(v->v.isEmpty()||v.size()>96*1024).isPresent() || lanceQuality.isPresent()
                && (ordinaryScalar.isPresent()||protectedLance.isPresent()||writeHead.isPresent()||materializationReader.isPresent()
                    ||materializationEmptyDeclaration.isPresent()||materializationNativeInput.isPresent()))
            throw new IllegalArgumentException("Original quality Lance cannot share a purpose");
        Objects.requireNonNull(ordinaryScalar,"ordinaryScalar");
        if(ordinaryScalar.filter(v->v.isEmpty()||v.size()>96*1024).isPresent()
                || ordinaryScalar.isPresent() && (writeHead.isPresent()||materializationReader.isPresent()||protectedLance.isPresent()
                        ||materializationEmptyDeclaration.isPresent()||materializationNativeInput.isPresent()))
            throw new IllegalArgumentException("Ordinary scalar SELECT cannot share a purpose");
        Objects.requireNonNull(protectedLance,"protectedLance");
        if(protectedLance.filter(v->v.isEmpty()||v.size()>96*1024).isPresent()
                || protectedLance.isPresent() && (writeHead.isPresent()||materializationReader.isPresent()||
                        materializationEmptyDeclaration.isPresent()||materializationNativeInput.isPresent()))
            throw new IllegalArgumentException("Protected Lance read cannot share a purpose");
        Objects.requireNonNull(writeHead, "writeHead");
        Objects.requireNonNull(materializationReader, "materializationReader");
        Objects.requireNonNull(materializationEmptyDeclaration,"materializationEmptyDeclaration");
        Objects.requireNonNull(materializationNativeInput,"materializationNativeInput");
        if(materializationNativeInput.filter(v->v.isEmpty()||v.size()>64*1024).isPresent()
                ||materializationNativeInput.isPresent()&&(writeHead.isEmpty()||materializationEmptyDeclaration.isPresent()
                    ||materializationReader.isPresent()))throw new IllegalArgumentException("Unexpected Native materialization source proof");
        if (materializationEmptyDeclaration.filter(v->v.isEmpty() || v.size()>64*1024).isPresent()
                || materializationEmptyDeclaration.isPresent() && (writeHead.isEmpty() || materializationReader.isPresent())) {
            throw new IllegalArgumentException("Empty materialization requires its original write head");
        }
        if (writeHead.isPresent() && materializationReader.isPresent()) {
            throw new IllegalArgumentException("A materialization reader cannot have a write grant");
        }
        if (originalControlEpoch <= 0) {
            throw new IllegalArgumentException("Task admission proof requires a positive original control epoch");
        }
        Objects.requireNonNull(expiresAt, "Task admission proof expiry");
    }

    /** The proof must still cover the local admission instant; an expired selection is unavailable. */
    public void requireFresh() {
        if (!expiresAt.isAfter(Instant.now())) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Original Worker task selection proof expired");
        }
    }
}
