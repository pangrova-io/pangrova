package org.pangrova.server.coordinator.http.endpoint;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.*;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.crypto.Sha256Digests;
import java.io.*;
import java.security.cert.X509Certificate;

/** A dedicated observer selected by Meta, behind the already-installed private mTLS listener only. */
@Path(IndexSnapshotReferenceExchange.PATH)
@Consumes(IndexSnapshotReferenceExchange.MEDIA)
@Produces(IndexSnapshotReferenceExchange.MEDIA)
public final class IndexSnapshotReferenceResource {
    @FunctionalInterface public interface Original {
        IndexSnapshotReferenceExchange.Confirmation verify(String writerLeaf,IndexSnapshotReferenceExchange.Known request);
    }
    private final int port;
    private final Original verifier;
    public IndexSnapshotReferenceResource(int port,Original verifier){
        this.port=org.pangrova.common.validation.Preconditions.checkPort(port,"Invalid private reference port");
        this.verifier=java.util.Objects.requireNonNull(verifier);
    }
    @POST public Response verify(InputStream payload,@Context ContainerRequestContext auth,@Context HttpServletRequest transport) throws IOException {
        if(transport==null || !transport.isSecure() || transport.getLocalPort()!=port
                || !"POST".equals(transport.getMethod()) || !IndexSnapshotReferenceExchange.PATH.equals(transport.getRequestURI())
                || transport.getQueryString()!=null)return Response.status(404).build();
        AuthenticationFilter.requireInternalServiceIdentity(auth);
        if(!(transport.getAttribute("jakarta.servlet.request.X509Certificate") instanceof X509Certificate[] chain)
                ||chain.length==0 ||chain[0]==null)return Response.status(403).build();
        if(payload==null || transport.getContentLengthLong()>IndexSnapshotReferenceExchange.REQUEST_LIMIT)return Response.status(413).build();
        var bytes=payload.readNBytes(IndexSnapshotReferenceExchange.REQUEST_LIMIT+1);
        if(bytes.length>IndexSnapshotReferenceExchange.REQUEST_LIMIT)return Response.status(413).build();
        final IndexSnapshotReferenceExchange.Known known;
        try{known=IndexSnapshotReferenceExchange.Known.parse(bytes);}catch(IllegalArgumentException|IOException e){return Response.status(400).build();}
        try{
            String leaf=Sha256Digests.sha256Hex(chain[0].getEncoded());
            return Response.ok(verifier.verify(leaf,known).bytes(),IndexSnapshotReferenceExchange.MEDIA)
                    .header("Cache-Control","no-store").build();
        }catch(java.security.cert.CertificateException|SecurityException e){return Response.status(403).build();}
        catch(RuntimeException unavailable){return Response.status(403).build();}
    }
}
