package org.pangrova.server.coordinator.http.endpoint;

import static org.pangrova.metastore.client.ManagedNativeSlotLocator.*;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.*;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.ManagedNativeSlotLocator;
import java.io.*;
import java.security.cert.X509Certificate;

@Path(PATH)
@Consumes(MEDIA)
public final class ManagedNativeSlotResource {
    @FunctionalInterface public interface Verify {
        void verify(String authenticatedWriter,ManagedNativeSlotLocator known)throws IOException;
        default void sdk(String writer,ManagedNativeSlotLocator known,DataInputStream elections)throws IOException{throw new SecurityException("No independent SDK role");}
    }
    private final int port;private final Verify observer;
    public ManagedNativeSlotResource(int port,Verify observer){
        this.port=org.pangrova.common.validation.Preconditions.checkPort(port,"Invalid native observer port");
        this.observer=java.util.Objects.requireNonNull(observer);
    }
    @POST @Consumes(org.pangrova.metastore.client.ManagedNativeSdkMessage.MEDIA)
    public Response sdk(InputStream payload,@Context ContainerRequestContext auth,@Context HttpServletRequest t)throws IOException{
        if(t==null||!t.isSecure()||t.getLocalPort()!=port||!"POST".equals(t.getMethod())||!PATH.equals(t.getRequestURI())||t.getQueryString()!=null)return Response.status(404).build();
        AuthenticationFilter.requireInternalServiceIdentity(auth);
        if(!(t.getAttribute("jakarta.servlet.request.X509Certificate") instanceof X509Certificate[] chain)||chain.length==0||chain[0]==null)return Response.status(403).build();
        if(payload==null||t.getContentLengthLong()<1||t.getContentLengthLong()>org.pangrova.metastore.client.ManagedNativeSdkMessage.MAX_BYTES)return Response.status(413).build();
        try{var fields=new DataInputStream(payload);var locator=org.pangrova.metastore.client.ManagedNativeSdkMessage.locator(fields);
            var writer=Sha256Digests.sha256Hex(chain[0].getEncoded());if(!writer.equals(locator.write().owner().coordinatorCertificate()))return Response.status(403).build();
            observer.sdk(writer,locator,fields);return Response.noContent().header("Cache-Control","no-store").build();
        }catch(java.security.cert.CertificateException|RuntimeException failure){return Response.status(403).build();}
        catch(IOException failure){return Response.status(503).build();}
    }

    @POST public Response verify(InputStream payload,@Context ContainerRequestContext auth,@Context HttpServletRequest t)throws IOException{
        if(t==null||!t.isSecure()||t.getLocalPort()!=port||!"POST".equals(t.getMethod())||!PATH.equals(t.getRequestURI())
                ||t.getQueryString()!=null)return Response.status(404).build();
        AuthenticationFilter.requireInternalServiceIdentity(auth);
        if(!(t.getAttribute("jakarta.servlet.request.X509Certificate") instanceof X509Certificate[] chain)
                ||chain.length==0||chain[0]==null)return Response.status(403).build();
        if(payload==null||t.getContentLengthLong()>MAX_BYTES)return Response.status(413).build();
        var raw=payload.readNBytes(MAX_BYTES+1);if(raw.length>MAX_BYTES)return Response.status(413).build();
        final ManagedNativeSlotLocator known;
        try{known=ManagedNativeSlotLocator.parse(raw);}catch(IOException|RuntimeException e){return Response.status(400).build();}
        try{
            String leaf=Sha256Digests.sha256Hex(chain[0].getEncoded());
            if(!leaf.equals(known.write().owner().coordinatorCertificate()))return Response.status(403).build();
            observer.verify(leaf,known);
            // Only hints to reread Meta. The requester's own authenticated selector is authoritative.
            return Response.noContent().header("Cache-Control","no-store").build();
        }catch(java.security.cert.CertificateException|RuntimeException e){return Response.status(403).build();}
        catch(IOException e){return Response.status(503).build();}
    }
}
