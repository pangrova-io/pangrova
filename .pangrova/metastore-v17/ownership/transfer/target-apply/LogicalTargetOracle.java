import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

/** Actual disposable PG16 test_decoding replication -> isolated spool and target oracle, not a production migrator. */
public final class LogicalTargetOracle {
    private static final String DB="test_v17_target_apply_oracle";
    private static final String SLOT="pangrova_v17_target_fixture_slot";
    private static String url,user;
    record Event(String lsn,String xid,String data){}
    record Position(String confirmed,String restart){}
    public static void main(String[] args)throws Exception{
        require(args.length==4&&"1".equals(System.getenv("PANGROVA_SYNTHETIC_PG_TEST")),
                "explicit synthetic disposable loopback authorization required: outputDir port user spoolDriver");
        Path output=Path.of(args[0]);Path driver=Path.of(args[3]);
        require(Files.isDirectory(output)&&Files.isRegularFile(driver),"missing fixture paths");
        try(var entries=Files.list(output)){require(entries.findAny().isEmpty(),"fixture output must be empty");}
        int port=Integer.parseInt(args[1]);require(port>0&&port<65536,"invalid fixture port");
        url="jdbc:postgresql://127.0.0.1:"+port+"/";user=args[2];
        try(Connection admin=connect("postgres");var stmt=admin.createStatement()){
            try(var row=stmt.executeQuery("SELECT current_setting('server_version'),current_setting('wal_level')")){
                require(row.next()&&row.getString(2).equals("logical"),"fixture logical WAL not enabled");
                System.out.println("SERVER="+row.getString(1)+" WAL_LEVEL="+row.getString(2));
            }
            try(var existing=stmt.executeQuery("SELECT count(*) FROM pg_replication_slots WHERE slot_name='"+SLOT+"'")){
                require(existing.next()&&existing.getInt(1)==0,"fixture slot already exists; refuse reuse");
            }
            stmt.execute("CREATE DATABASE "+DB);
            try{
                try(Connection source=connect(DB);var s=source.createStatement()){
                    s.execute("CREATE TABLE scope_state(id integer PRIMARY KEY, head text NOT NULL)");
                    s.execute("CREATE TABLE scope_receipt(id integer PRIMARY KEY, decision text NOT NULL)");
                    s.execute("INSERT INTO scope_state VALUES(1,'baseline'),(9,'delete_me')");
                }
                String base;String snapshotHash;
                try(Connection creator=replication()){
                    var slot=creator.unwrap(PGConnection.class).getReplicationAPI().createReplicationSlot().logical()
                            .withSlotName(SLOT).withOutputPlugin("test_decoding").make();
                    base=slot.getConsistentPoint().asString();String snapshot=slot.getSnapshotName();
                    require(snapshot!=null&&snapshot.matches("[A-Za-z0-9-]+"),"no actual exported snapshot");
                    try(Connection importer=connect(DB);Connection writerA=connect(DB);Connection writerB=connect(DB)){
                        importer.setAutoCommit(false);
                        try(var s=importer.createStatement()){
                            s.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
                            s.execute("SET TRANSACTION SNAPSHOT '"+snapshot+"'");
                        }
                        String baseline=projection(importer);
                        require(baseline.equals("state:1:baseline\nstate:9:delete_me\n"),"bad exported fixture baseline");
                        Files.writeString(output.resolve("baseline.txt"),baseline);
                        snapshotHash=HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(baseline.getBytes(StandardCharsets.UTF_8)));
                        writerA.setAutoCommit(false);writerB.setAutoCommit(false);
                        try(var a=writerA.createStatement();var b=writerB.createStatement()){
                            a.executeUpdate("UPDATE scope_state SET head='first_commit' WHERE id=1");
                            a.executeUpdate("INSERT INTO scope_receipt VALUES(1,'accepted')");writerA.commit();
                            a.executeUpdate("INSERT INTO scope_state VALUES(2,'rolled_back')");writerA.rollback();
                            a.executeUpdate("DELETE FROM scope_state WHERE id=9");
                            a.executeUpdate("INSERT INTO scope_state VALUES(3,'second_commit')");writerA.commit();
                            // Overlapping transactions commit in the reverse order of their initial row WAL events.
                            a.executeUpdate("INSERT INTO scope_state VALUES(5,'late_commit_A')");
                            b.executeUpdate("INSERT INTO scope_state VALUES(6,'earlier_commit_B')");writerB.commit();writerA.commit();
                        }
                        require(projection(importer).equals(baseline),"exported snapshot mixed concurrent writes");importer.commit();
                    }
                }
                System.out.println("ACTUAL_EXPORTED_SNAPSHOT_AND_OVERLAPPING_TRANSACTIONS=PASS");
                try(Connection source=connect(DB)){
                    writeIdentity(output,source,base,snapshotHash);
                    Position before=position(source);writePosition(output.resolve("before1.tsv"),before);
                    List<Event> first;
                    try(Connection reader=replication();PGReplicationStream stream=stream(reader,base)){
                        first=readCommitted(stream,4);
                    }
                    require(before.equals(position(source)),"unacknowledged stream changed source confirmation");
                    require(first.stream().noneMatch(e->e.data.contains("rolled_back")),"rollback emitted");
                    require(first.stream().filter(e->e.data.startsWith("table ")).count()==6,"missing original row events");
                    int posA=-1,posB=-1;
                    for(int i=0;i<first.size();i++){if(first.get(i).data.contains("late_commit_A"))posA=i;if(first.get(i).data.contains("earlier_commit_B"))posB=i;}
                    require(posB>=0&&posA>posB,"logical order not committed order");
                    require(LogSequenceNumber.valueOf(first.get(posA).lsn).compareTo(LogSequenceNumber.valueOf(first.get(posB).lsn))<0,
                            "fixture did not prove cross-transaction row LSN regression");
                    writeEvents(output.resolve("events1.tsv"),first);
                    runDriver(driver,output,"stage1");
                    require(before.equals(position(source)),"local spool advanced source before explicit feedback");
                    try(var s=source.createStatement()){s.executeUpdate("INSERT INTO scope_state VALUES(7,'after_first_cut')");}
                    // Replay unconfirmed original source groups, compare exact bytes/LSN/XID, send only already durable COMMIT position.
                    String firstCut=first.get(first.size()-1).lsn;
                    try(Connection reader=replication();PGReplicationStream stream=stream(reader,base)){
                        List<Event> repeated=readCommitted(stream,4);
                        require(repeated.equals(first),"source replay differs from durable spool");
                        feedback(stream,firstCut);
                    }
                    Position after1=awaitConfirmation(source,firstCut);writePosition(output.resolve("after1.tsv"),after1);
                    runDriver(driver,output,"observe1");
                    writePosition(output.resolve("before2.tsv"),after1);
                    Files.writeString(output.resolve("final-state.txt"),projection(source));
                    List<Event> second;
                    // An intentionally old requested start cannot rewind the confirmed slot.
                    try(Connection reader=replication();PGReplicationStream stream=stream(reader,base)){
                        second=readCommitted(stream,1);
                        require(second.stream().anyMatch(e->e.data.contains("after_first_cut")),"later commit not delivered");
                        require(second.stream().noneMatch(e->e.data.contains("first_commit")||e.data.contains("late_commit_A")),
                                "old requested position rewound confirmed interval");
                        writeEvents(output.resolve("events2.tsv"),second);
                        runDriver(driver,output,"stage2");
                        require(position(source).equals(after1),"second local spool advanced source before explicit feedback");
                        feedback(stream,second.get(second.size()-1).lsn);
                    }
                    Position after2=awaitConfirmation(source,second.get(second.size()-1).lsn);writePosition(output.resolve("after2.tsv"),after2);
                    runDriver(driver,output,"observe2");
                    runDriver(driver,output,"verify_target");
                    System.out.println("ACTUAL_EXACT_COMMIT_FEEDBACK_DID_NOT_SWALLOW_LATER_TRANSACTION=PASS");
                }
            }finally{
                try(Connection source=connect(DB);var drop=source.prepareStatement(
                        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=? AND database=current_database()")){
                    drop.setString(1,SLOT);drop.execute();}
                stmt.execute("DROP DATABASE "+DB);
                try(var cleanup=stmt.executeQuery("SELECT (SELECT count(*) FROM pg_replication_slots WHERE slot_name='"+SLOT+"'),(SELECT count(*) FROM pg_database WHERE datname='"+DB+"')")){
                    require(cleanup.next()&&cleanup.getInt(1)==0&&cleanup.getInt(2)==0,"fixture cleanup incomplete");
                    System.out.println("OWN_FIXTURE_DATABASE_AND_SLOT_REMOVED=PASS");
                }
            }
        }
    }
    private static void feedback(PGReplicationStream stream,String exactCommit)throws Exception{
        var cut=LogSequenceNumber.valueOf(exactCommit);
        require(cut.equals(stream.getLastReceiveLSN()),"not positioned at exact durable COMMIT boundary");
        stream.setAppliedLSN(cut);stream.setFlushedLSN(cut);stream.forceUpdateStatus();
        // No further keepalive/message processing after the explicit fixed cut on this stream.
    }
    private static Position awaitConfirmation(Connection source,String expected)throws Exception{
        var cut=LogSequenceNumber.valueOf(expected);long end=System.nanoTime()+Duration.ofSeconds(5).toNanos();
        while(System.nanoTime()<end){Position p=position(source);int compare=LogSequenceNumber.valueOf(p.confirmed).compareTo(cut);
            require(compare<=0,"server confirmation exceeded exact staged boundary");if(compare==0)return p;
            TimeUnit.MILLISECONDS.sleep(20);}
        throw new AssertionError("source did not confirm exact staged boundary");
    }
    private static void writeIdentity(Path output,Connection source,String base,String snapshotHash)throws Exception{
        try(var s=source.createStatement();var row=s.executeQuery("SELECT system_identifier::text,(SELECT oid::text FROM pg_database WHERE datname=current_database()) FROM pg_control_system()")){
            require(row.next(),"missing actual source cluster/database identity");
            List<String> lines=List.of("cluster_system_id\t"+row.getString(1),"database_oid\t"+row.getString(2),"slot\t"+SLOT,
                    "plugin\ttest_decoding","export_id\t"+UUID.randomUUID(),"base_lsn\t"+base,"snapshot_sha256\t"+snapshotHash);
            Files.write(output.resolve("source.tsv"),lines);
        }
    }
    private static void writePosition(Path file,Position p)throws Exception{Files.write(file,List.of("confirmed_lsn\t"+p.confirmed,"restart_lsn\t"+p.restart,
                "continuity\texclusive-synthetic-export"));}
    private static Position position(Connection source)throws Exception{
        try(var s=source.prepareStatement("SELECT confirmed_flush_lsn::text,restart_lsn::text,plugin,database FROM pg_replication_slots WHERE slot_name=?")){
            s.setString(1,SLOT);try(var row=s.executeQuery()){
                require(row.next()&&row.getString(3).equals("test_decoding")&&row.getString(4).equals(DB),"source slot identity mismatch");
                return new Position(row.getString(1),row.getString(2));}}
    }
    private static List<Event> readCommitted(PGReplicationStream stream,int count)throws Exception{
        List<Event> out=new ArrayList<>();String xid=null;int complete=0;long end=System.nanoTime()+Duration.ofSeconds(10).toNanos();
        while(System.nanoTime()<end&&complete<count){ByteBuffer bytes=stream.readPending();
            if(bytes==null){TimeUnit.MILLISECONDS.sleep(10);continue;}
            String data=StandardCharsets.UTF_8.decode(bytes).toString();String lsn=stream.getLastReceiveLSN().asString();
            if(data.startsWith("BEGIN ")){require(xid==null,"nested transaction");xid=data.substring(6);}
            require(xid!=null,"row or commit without original transaction");
            out.add(new Event(lsn,xid,data));require(out.size()<=1024,"bounded fixture too many messages");
            if(data.startsWith("COMMIT ")){require(data.equals("COMMIT "+xid),"wrong commit xid");xid=null;complete++;}
        }
        require(complete==count&&xid==null,"incomplete committed group stream");return List.copyOf(out);
    }
    private static void writeEvents(Path file,List<Event> events)throws Exception{
        Files.write(file,events.stream().map(e->e.lsn+"\t"+e.xid+"\t"+e.data).toList());
    }
    private static String projection(Connection source)throws Exception{
        StringBuilder result=new StringBuilder();
        try(var s=source.createStatement();var rows=s.executeQuery("SELECT id,head FROM scope_state ORDER BY id")){
            while(rows.next())result.append("state:").append(rows.getInt(1)).append(':').append(rows.getString(2)).append('\n');}
        try(var s=source.createStatement();var rows=s.executeQuery("SELECT id,decision FROM scope_receipt ORDER BY id")){
            while(rows.next())result.append("receipt:").append(rows.getInt(1)).append(':').append(rows.getString(2)).append('\n');}
        return result.toString();
    }
    private static void runDriver(Path driver,Path output,String mode)throws Exception{
        var command=new ProcessBuilder("python3",driver.toString(),output.toString(),mode).inheritIO();
        command.environment().put("PYTHONDONTWRITEBYTECODE","1");var process=command.start();
        if(!process.waitFor(20,TimeUnit.SECONDS)){process.destroyForcibly();process.waitFor(5,TimeUnit.SECONDS);throw new AssertionError("offline spool bridge timeout");}
        require(process.exitValue()==0,"offline spool bridge rejected fixture");
    }
    private static PGReplicationStream stream(Connection c,String lsn)throws Exception{
        return c.unwrap(PGConnection.class).getReplicationAPI().replicationStream().logical().withSlotName(SLOT)
                .withStartPosition(LogSequenceNumber.valueOf(lsn)).withSlotOption("include-xids",true)
                .withSlotOption("skip-empty-xacts",true).withStatusInterval(1,TimeUnit.SECONDS).start();
    }
    private static Connection connect(String db)throws Exception{return DriverManager.getConnection(url+db,user,"");}
    private static Connection replication()throws Exception{
        Properties p=new Properties();p.setProperty("user",user);p.setProperty("replication","database");
        p.setProperty("assumeMinServerVersion","9.4");p.setProperty("preferQueryMode","simple");return DriverManager.getConnection(url+DB,p);
    }
    private static void require(boolean condition,String error){if(!condition)throw new AssertionError(error);}
}
