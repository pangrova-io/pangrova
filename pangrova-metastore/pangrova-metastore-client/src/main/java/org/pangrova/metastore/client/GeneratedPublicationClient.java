package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Publish one exact generated-column manifest under the current maintenance term. */
@Internal
public final class GeneratedPublicationClient extends SourceObjectTransfer<GeneratedPublicationClient.Intent,
        SourceObjectTransfer.Phase> {
    private static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_QUERY = 128;
    private static final String INVALID = "Invalid generated publication";
    private static final byte[] DOMAIN = ascii("PANGROVA-META-GENERATED-PUBLICATION-V17\0");

    GeneratedPublicationClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                SourceAuthorityEntered.Kind.GENERATED_PUBLICATION);
    }

    public GeneratedWorkReader work() {
        return new GeneratedWorkReader(channel, route);
    }

    /** The manifest key is a function of the original work, build proof and immutable bytes. */
    public static String key(String proposal, String build, String digest) {
        digestBytes(proposal);
        digestBytes(build);
        digestBytes(digest);
        return "generated/" + proposal + "/" + build + "/" + digest + ".manifest";
    }

    public record Manifest(String query, String proposal, String build, ExactObjectRevision.Target target,
            String digest) {
        public Manifest {
            if (query.isBlank() || target.sizeBytes() <= 0 || target.sizeBytes() > MAX_BYTES
                    || !target.objectKey().endsWith("/" + key(proposal, build, digest))) {
                throw invalid(INVALID);
            }
        }

        private ObjectTarget destination() {
            return new ObjectTarget(target, digest);
        }
    }

    public record Intent(SourceCoordinatorActor actor, CoordinatorProcessFence holder, long term,
            long revision, Manifest manifest, java.util.Optional<ByteString> definitions) implements TransferIdentity {
        public Intent(SourceCoordinatorActor actor, CoordinatorProcessFence holder, long term, long revision, Manifest manifest) {
            this(actor,holder,term,revision,manifest,java.util.Optional.empty());
        }
        public Intent {
            CoordinatorMembershipIntentCodec.requireFence(holder);
            if (term <= 0 || revision <= 0 || manifest == null
                    || !actor.coordinatorId().equals(holder.getIdentity().getCoordinatorId())
                    || !actor.coordinatorIncarnation().equals(holder.getIdentity().getIncarnation())) {
                throw invalid(INVALID);
            }
        }

        @Override
        public String coordinatorCertificate() {
            return HexFormat.of().formatHex(actor.certificateSha256());
        }

        @Override
        public ProviderActor provider() {
            return new ProviderActor(coordinatorCertificate(), actor.enrollmentRevision());
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Phase phase, Instant deadline) {
            var body = SourceCatalogIntentCodec.encode(out -> {
                out.write(actor.certificateSha256());
                out.writeLong(actor.enrollmentRevision());
                CoordinatorMembershipIntentCodec.fence(out, holder);
                out.writeLong(term);
                out.writeLong(revision);
                text(out, manifest.query(), MAX_QUERY);
                out.write(digestBytes(manifest.proposal()));
                out.write(digestBytes(manifest.build()));
                var target = manifest.destination();
                out.write(ImmutableRootRefCodec.encodeTarget(target, MAX_BYTES));
                if (phase instanceof Reserve && definitions.isPresent()) {
                    var complete = definitions.orElseThrow();
                    if (complete.isEmpty() || complete.size() > 448 * 1024) throw invalid(INVALID);
                    out.writeByte(6);
                    out.writeInt(complete.size());
                    complete.writeTo(out);
                } else {
                    out.writeByte(phase.tag());
                }
                if (phase instanceof Transferred proof) {
                    var exact = new ObjectRef(proof.original(), manifest.digest());
                    target.requireMatches(exact, MAX_BYTES);
                    out.write(digestBytes(proof.startSha256()));
                    ImmutableRootRefCodec.writeObject(out, exact);
                }
            });
            var operation = ByteString.copyFrom(hash(DOMAIN, body));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_GENERATED_PUBLICATION_VALUE, operation, body, deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setGeneratedPublication(command.envelope()).build();
        }
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Phase phase, Instant deadline) {
        return intent.request(route, phase, deadline);
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Phase phase,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.hasGeneratedPublicationSha256()
                || !receipt.getGeneratedPublicationSha256().equals(request.getOperationId())) throw invalid(INVALID);
        return receipt;
    }
}
