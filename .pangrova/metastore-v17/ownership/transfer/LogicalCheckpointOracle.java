import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

/** Actual official PG16 test_decoding/stream replication oracle. Synthetic disposable source and local spool only. */
public final class LogicalCheckpointOracle {
    private static final String DB="test_v17_logical_checkpoint_oracle";
    private static final String SLOT="pangrova_v17_s38_fixture_slot";
    private static String url;
    private static String user;
    record Change(String lsn,String xid,String data){}
    public static void main(String[] args)throws Exception{
        require(args.length == 3 && "1".equals(System.getenv("PANGROVA_SYNTHETIC_PG_TEST")),
                "explicitly authorize only a disposable synthetic loopback PostgreSQL instance: outputDir port user");
        int port=Integer.parseInt(args[1]);require(port>0&&port<65536,"invalid disposable port");
        url="jdbc:postgresql://127.0.0.1:"+port+"/"; user=args[2];
        Path output=Path.of(args[0]);
        try(Connection admin=connect("postgres");var st=admin.createStatement()){
            try(var status=st.executeQuery("SELECT current_setting('server_version'),current_setting('wal_level')")){
                require(status.next(),"missing database runtime status");System.out.println("SERVER="+status.getString(1)+" WAL_LEVEL="+status.getString(2));
            }
            try(var existing=st.executeQuery("SELECT count(*) FROM pg_replication_slots WHERE slot_name='"+SLOT+"'")){
                require(existing.next()&&existing.getInt(1)==0,"fixture slot already exists; refuse reuse");
            }
            st.execute("CREATE DATABASE "+DB);
            try{
                try(Connection source=connect(DB);var sql=source.createStatement()){
                    sql.execute("CREATE TABLE scope_state(id integer PRIMARY KEY, head text NOT NULL)");
                    sql.execute("CREATE TABLE scope_receipt(id integer PRIMARY KEY, decision text NOT NULL)");
                    sql.execute("CREATE UNLOGGED TABLE volatile_fixture(id integer PRIMARY KEY)");
                    sql.execute("CREATE SEQUENCE fixture_sequence");
                    sql.execute("INSERT INTO scope_state VALUES(1,'baseline'),(9,'delete_me')");
                }
                LogSequenceNumber base;
                try(Connection creator=replication()){
                    var slot=creator.unwrap(PGConnection.class).getReplicationAPI().createReplicationSlot().logical()
                            .withSlotName(SLOT).withOutputPlugin("test_decoding").make();
                    base=slot.getConsistentPoint();
                    String snapshot=slot.getSnapshotName();
                    require(snapshot!=null&&snapshot.matches("[A-Za-z0-9-]+"),"no actual exported snapshot");
                    try(Connection importer=connect(DB);Connection writer=connect(DB)){
                        importer.setAutoCommit(false);
                        try(var s=importer.createStatement()){
                            s.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
                            s.execute("SET TRANSACTION SNAPSHOT '"+snapshot+"'");
                            require(rows(importer).equals(List.of("1:baseline","9:delete_me")),"wrong exported baseline");
                        }
                        writer.setAutoCommit(false);
                        try(var s=writer.createStatement()){
                            s.executeUpdate("UPDATE scope_state SET head='first_commit' WHERE id=1");
                            s.executeUpdate("INSERT INTO scope_receipt VALUES(1,'accepted')");
                            writer.commit();
                            s.executeUpdate("INSERT INTO scope_state VALUES(2,'rolled_back')");
                            writer.rollback();
                            s.executeUpdate("DELETE FROM scope_state WHERE id=9");
                            s.executeUpdate("INSERT INTO scope_state VALUES(3,'second_commit')");
                            writer.commit();
                            // These are not ordinary row-change replication facts.
                            s.execute("SELECT nextval('fixture_sequence')");
                            s.execute("INSERT INTO volatile_fixture VALUES(7)");
                            s.execute("CREATE TABLE fixture_ddl_not_a_change(id integer)");
                            writer.commit();
                        }
                        require(rows(importer).equals(List.of("1:baseline","9:delete_me")),"snapshot mixed revisions");
                        importer.commit();
                    }
                }
                System.out.println("EXPORTED_SNAPSHOT_FIXED_BEFORE_CONCURRENT_WRITES=PASS");
                try(Connection source=connect(DB)){
                    String originalConfirm=confirmed(source);
                    var first=changes(source,false);
                    require(first.equals(changes(source,false)),"unacknowledged exact replay differs");
                    require(originalConfirm.equals(confirmed(source)),"peek advanced source confirmation");
                    require(transactions(first)==2 && first.stream().filter(c->c.data.contains("table public.scope_state:")).count()==3
                            && first.stream().filter(c->c.data.contains("table public.scope_receipt:")).count()==1,"transaction or row coverage differs");
                    require(first.stream().noneMatch(c->c.data.contains("rolled_back")||c.data.contains("volatile_fixture")
                            ||c.data.contains("fixture_sequence")||c.data.contains("fixture_ddl_not_a_change")),"uncommitted/nonlogical data observed");
                    require(rows(source).equals(List.of("1:first_commit","3:second_commit")),"wrong current source projection");
                    System.out.println("COMMITTED_MULTI_RELATION_TRANSACTIONS_AND_ROLLBACK=PASS");
                    System.out.println("DDL_SEQUENCE_UNLOGGED_REQUIRE_SEPARATE_PROOF=PASS");
                    System.out.println("NO_FEEDBACK_EXACT_REPLAY_AND_UNCHANGED_CONFIRMED_LSN=PASS");
                    // Test-only durable spool, not a proposed Meta persistence engine or wire encoding.
                    byte[] payload=String.join("\n",first.stream().map(c->c.lsn+"\t"+c.xid+"\t"+c.data).toList()).getBytes(StandardCharsets.UTF_8);
                    Path spool=output.resolve("synthetic-committed-events.tsv");
                    try(FileChannel f=FileChannel.open(spool,StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE)){
                        ByteBuffer buffer=ByteBuffer.wrap(payload);while(buffer.hasRemaining())f.write(buffer);f.force(true);
                    }
                    try(FileChannel parent=FileChannel.open(output,StandardOpenOption.READ)){parent.force(true);}
                    require(MessageDigest.isEqual(MessageDigest.getInstance("SHA-256").digest(payload),
                            MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(spool))),"durable spool readback mismatch");
                    var consumed=changes(source,true);
                    require(consumed.equals(first),"acknowledged transaction group differs");
                    String advanced=confirmed(source);
                    require(LogSequenceNumber.valueOf(advanced).compareTo(LogSequenceNumber.valueOf(originalConfirm))>0,
                            "source confirmed position did not advance");
                    require(changes(source,false).isEmpty(),"acknowledged events still present");
                    System.out.println("EXACT_DURABLE_SPOOL_BEFORE_SOURCE_CONFIRMATION=PASS");
                    require(base.compareTo(LogSequenceNumber.valueOf(advanced))<0,"restored target checkpoint not behind source");
                    System.out.println("RESTORED_OLD_TARGET_BEHIND_CONFIRMED_REQUIRES_SPOOL_OR_RESEED=PASS");
                    try(var s=source.createStatement()){s.executeUpdate("INSERT INTO scope_state VALUES(4,'after_confirmation')");}
                }
                try(Connection conn=replication();PGReplicationStream stream=conn.unwrap(PGConnection.class).getReplicationAPI()
                        .replicationStream().logical().withSlotName(SLOT).withStartPosition(base)
                        .withSlotOption("skip-empty-xacts",true).withStatusInterval(1,TimeUnit.SECONDS).start()){
                    List<String> seen=new ArrayList<>();long until=System.nanoTime()+Duration.ofSeconds(8).toNanos();
                    while(System.nanoTime()<until){
                        ByteBuffer bytes=stream.readPending();
                        if(bytes==null){TimeUnit.MILLISECONDS.sleep(10);continue;}
                        String msg=StandardCharsets.UTF_8.decode(bytes).toString();seen.add(msg);
                        if(msg.startsWith("COMMIT "))break;
                    }
                    require(seen.stream().anyMatch(s->s.contains("after_confirmation"))&&seen.stream().anyMatch(s->s.startsWith("COMMIT ")),
                            "actual START_REPLICATION did not deliver post-feedback commit");
                    require(seen.stream().noneMatch(s->s.contains("first_commit")||s.contains("second_commit")||s.contains("accepted")),
                            "old requested starting checkpoint rewound confirmed source slot");
                    System.out.println("START_REPLICATION_OLD_REQUEST_CANNOT_REWIND_CONFIRMED_SLOT=PASS");
                }
            }finally{
                // This database was created by this invocation. Remove only its own named fixture slot.
                try(Connection source=connect(DB);var drop=source.prepareStatement(
                        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=? AND database=current_database()")){
                    drop.setString(1,SLOT);drop.execute();}
                st.execute("DROP DATABASE "+DB);
                try(var cleanup=st.executeQuery("SELECT (SELECT count(*) FROM pg_replication_slots WHERE slot_name='"+SLOT+"'),(SELECT count(*) FROM pg_database WHERE datname='"+DB+"')")){
                    require(cleanup.next()&&cleanup.getInt(1)==0&&cleanup.getInt(2)==0,"fixture cleanup incomplete");System.out.println("OWN_FIXTURE_DATABASE_AND_SLOT_REMOVED=PASS");
                }
            }
        }
    }
    private static int transactions(List<Change> events){
        int count=0;String active=null;
        for(Change event:events){
            if(event.data.startsWith("BEGIN ")){require(active==null,"nested logical transaction");active=event.xid;}
            else if(event.data.startsWith("COMMIT ")){require(active!=null&&active.equals(event.xid),"commit xid differs");active=null;count++;}
            else require(active!=null&&active.equals(event.xid),"change escaped its transaction");
        }
        require(active==null,"unterminated logical transaction");return count;
    }
    private static List<Change> changes(Connection conn,boolean consume)throws Exception{
        String function=consume?"pg_logical_slot_get_changes":"pg_logical_slot_peek_changes";
        try(var st=conn.prepareStatement("SELECT lsn::text,xid::text,data FROM "+function+"(?,NULL,NULL,'include-xids','1','skip-empty-xacts','1')")){
            st.setString(1,SLOT);try(var rows=st.executeQuery()){List<Change> out=new ArrayList<>();while(rows.next())out.add(new Change(rows.getString(1),rows.getString(2),rows.getString(3)));return out;}}
    }
    private static String confirmed(Connection conn)throws Exception{
        try(var s=conn.prepareStatement("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=?")){
            s.setString(1,SLOT);try(var rows=s.executeQuery()){require(rows.next(),"slot absent");return rows.getString(1);}}
    }
    private static List<String> rows(Connection conn)throws Exception{
        try(var st=conn.createStatement();var rows=st.executeQuery("SELECT id||':'||head FROM scope_state ORDER BY id")){
            List<String> out=new ArrayList<>();while(rows.next())out.add(rows.getString(1));return out;}
    }
    private static Connection connect(String db)throws Exception{return DriverManager.getConnection(url+db,user,"");}
    private static Connection replication()throws Exception{
        Properties p=new Properties();p.setProperty("user",user);p.setProperty("replication","database");p.setProperty("assumeMinServerVersion","9.4");p.setProperty("preferQueryMode","simple");
        return DriverManager.getConnection(url+DB,p);
    }
    private static void require(boolean valid,String message){if(!valid)throw new AssertionError(message);}
}
