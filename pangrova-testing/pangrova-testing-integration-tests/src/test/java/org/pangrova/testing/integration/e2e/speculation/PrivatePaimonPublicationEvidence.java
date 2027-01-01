package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Independent read-only witness of the two original native SDK commit requests accepted by Raft. */
public final class PrivatePaimonPublicationEvidence {
    private PrivatePaimonPublicationEvidence() {}

    public static void install(Path directory) {
        ProcessMutationFaults.install(new ClientInterceptor() {
            @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method, CallOptions options,
                    Channel channel) {
                return new SimpleForwardingClientCall<>(channel.newCall(method,options)) {
                    private volatile SourceAuthorityMutationRequest original;
                    @Override public void sendMessage(Q value) {
                        if (value instanceof SourceAuthorityMutationRequest request && request.hasPaimonPublication()) original=request;
                        super.sendMessage(value);
                    }
                    @Override public void start(Listener<S> listener,Metadata headers) {
                        super.start(new SimpleForwardingClientCallListener<>(listener) {
                            @Override public void onMessage(S value) {
                                var request=original;
                                if(request!=null && value instanceof SourceAuthorityMutationResponse reply && reply.hasReceipt()) {
                                    var r=reply.getReceipt();
                                    if(!request.getOperationId().equals(r.getOperationId()) || !r.getOperationId().equals(r.getPaimonPublicationSha256())
                                            || !request.getIntentSha256().equals(r.getIntentSha256()) || !r.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                                            || !r.hasAppliedRevision() || r.getAppliedRevision()<=0) throw new IllegalStateException("Foreign publication receipt");
                                    record(directory,request.getPaimonPublication().getCanonicalOriginalBody(),r.getAppliedRevision());
                                }
                                super.onMessage(value);
                            }
                        },headers);
                    }
                };
            }
        });
    }

    private static void record(Path root,ByteString body,long revision) {
        try(var in=new DataInputStream(body.newInput())) {
            var query=UUID.fromString(in.readUTF());
            in.readUTF();in.readUTF();in.skipNBytes(8+32+8+32);
            var principal=in.readUTF();in.skipNBytes(8);
            var tenant=in.readUTF();var catalog=in.readUTF();in.readUTF();var schema=in.readUTF();var table=in.readUTF();
            if(!principal.equals(ProcessSecurityAuthority.USER) || !tenant.equals(ProcessSecurityAuthority.TENANT)
                    || !catalog.equals("private_lake") || !schema.equals("db") || !table.equals("docs")) return;
            var uuid=new UUID(in.readLong(),in.readLong());
            in.skipNBytes(8+8+32+8);long parent=in.readLong();int action=in.readUnsignedByte();
            if(action!=6 && action!=7) return;
            if(parent<0 || parent>1) throw new IllegalStateException("Unexpected private original parent");
            if(action==6) {
                int ordinal=in.readInt(),size=in.readUnsignedShort();
                if(ordinal<0 || ordinal>=86 || size==0 || size>48*1024 || size!=in.available()) throw new IOException("Invalid SDK chunk");
                save(root,query+"."+ordinal+".sdk",in.readNBytes(size));
            } else {
                var reference=new UUID(in.readLong(),in.readLong());
                var sha=HexFormat.of().formatHex(in.readNBytes(32));int size=in.readInt();
                in.skipNBytes(32);int count=in.readUnsignedShort();
                if (size<1 || size>4*1024*1024 || count<1 || count>512 || in.available()!=32*count) throw new IOException("Invalid SDK commit");
                var bytes=new ByteArrayOutputStream(size);
                for(int offset=0,index=0;offset<size;offset+=48*1024,index++) {
                    var chunk=Files.readAllBytes(root.resolve(query+"."+index+".sdk"));
                    if(chunk.length!=Math.min(48*1024,size-offset)) throw new IOException("Wrong original SDK chunk length");
                    bytes.writeBytes(chunk);
                }
                var wire=bytes.toByteArray();
                if (!HexFormat.of().formatHex(PaimonCatalogProposal.newRequestDigest().digest(wire)).equals(sha)) throw new IOException("SDK request bytes differ from committed original");
                save(root,query+".native-request",wire);
                save(root,query+".native-commit",String.join("\n",uuid.toString(),Long.toString(parent),
                        reference.toString(),Long.toString(revision)).getBytes(StandardCharsets.UTF_8));
            }
        } catch(IOException malformed) { throw new UncheckedIOException(malformed); }
    }

    private static void save(Path root,String name,byte[] data)throws IOException {
        var path=root.resolve(name);
        if(Files.exists(path)) {
            if(!Arrays.equals(Files.readAllBytes(path),data)) throw new IOException("Changed original native receipt");
            return;
        }
        var tmp=Files.createTempFile(root,"native-",".tmp");Files.write(tmp,data);
        Files.move(tmp,path,StandardCopyOption.ATOMIC_MOVE);
    }
}
