package org.pangrova.connector.iceberg;

import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.*;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.IcebergSdkReopen;
import java.io.*;
import java.util.*;

/** Local, read-only plugin view. No generic FileIO, provider credential, HEAD, listing or path outside either authenticated snapshot. */
final class IcebergReopenFileIO implements IcebergOriginalFileIO {
    private final transient Map<String,Receipt> retained;
    private final transient IcebergSdkReopen.Reader reader;
    private final transient String root;
    private final transient Runnable current;
    IcebergReopenFileIO(IcebergSdkReopen.Input input,IcebergSdkReopen.Reader reader,Runnable current){
        this.reader=Objects.requireNonNull(reader);this.current=Objects.requireNonNull(current);root=input.plan().scope().tableRoot();
        var all=new HashMap<>(input.parent());all.putAll(input.selected());all.put(input.base().uri(),input.base());retained=Map.copyOf(all);
    }
    @Override public InputFile newInputFile(String uri){
        current.run();var exact=Objects.requireNonNull(retained.get(uri),"File not selected by original PIM1");
        return new InputFile(){
            @Override public long getLength(){return exact.bytes();}
            @Override public boolean exists(){current.run();return true;}
            @Override public String location(){return uri;}
            @Override public SeekableInputStream newStream(){
                current.run();if(!uri.startsWith(root+"/metadata/")||exact.bytes()<=0||exact.bytes()>IcebergPublicationMetadata.MAX_METADATA_BYTES)
                    throw new SecurityException("Only bounded exact SDK metadata may be opened");
                try{var bytes=reader.metadata(exact,IcebergPublicationMetadata.MAX_METADATA_BYTES);current.run();
                    if(bytes.length!=exact.bytes()||!Sha256Digests.sha256Hex(bytes).equals(exact.sha256()))throw new IOException("Independent SDK member changed");
                    return new InMemoryInputFile(uri,bytes).newStream();
                }catch(IOException e){throw new UncheckedIOException(e);}
            }
        };
    }
    @Override public InputFile newInputFile(String uri,long n){var file=newInputFile(uri);if(n!=file.getLength())throw new IllegalArgumentException("Wrong original member length");return file;}
    @Override public OutputFile newOutputFile(String p){throw new UnsupportedOperationException("Independent verifier is read-only");}
    @Override public void deleteFile(String p){throw new UnsupportedOperationException("Independent verifier is read-only");}
    @java.io.Serial private void writeObject(ObjectOutputStream ignored)throws IOException{throw new NotSerializableException("Original SDK verifier is process local");}
}
