package flow;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.*;
import static flow.Saga.*;

class SagaTest {
    Saga s;
    UUID id;
    @BeforeEach void setup(){
        id=UUID.randomUUID();
        s=new Saga(new DriverManagerDataSource("jdbc:h2:mem:"+id+";DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"));
    }
    void drain(){
        while(!s.pending().isEmpty()){
            for(String raw:s.pending()){
                assertTrue(s.receive(raw));
                assertFalse(s.receive(raw));
                s.ack(decode(raw).event());
            }
        }
    }
    @Test void outcomes(){
        for(var fault:Fault.values()){
            var order=new Order(UUID.randomUUID(),3,fault);s.start(order);s.start(order);drain();
            var view=s.db.queryForMap("SELECT * FROM projection WHERE saga=?",order.id());
            assertEquals(fault==Fault.NONE?"SHIPPED":"CANCELLED",view.get("state"));
            assertEquals(0,view.get("reserved"));
            assertEquals(fault==Fault.NONE?3750:0,view.get("paid"));
            int n=s.events(order.id()).size();
            assertEquals(n,s.replay(order.id()));
            assertEquals(n,s.events(order.id()).size());
            assertTrue(s.pending().isEmpty());
        }
    }
    @Test void compensation(){
        s.start(new Order(id,4,Fault.DISPATCH));drain();
        assertEquals(List.of(Step.CREATED,Step.RESERVED,Step.PAID,Step.DISPATCH_FAILED,Step.REFUNDED,Step.RELEASED,Step.CANCELLED),
            s.events(id).stream().map(Event::step).toList());
    }
    @Test void registry(){
        record Broken(int version,UUID event){}
        Registry.verify("orders.v1",Event.class);
        assertThrows(IllegalArgumentException.class,()->Registry.verify("orders.v1",Broken.class));
        assertThrows(IllegalArgumentException.class,()->Registry.verify("orders.v2",Event.class));
    }
    @Test void schema(){
        s.start(new Order(id,2,Fault.PAYMENT));String raw=s.pending().getFirst();
        for(String bad:List.of("{}",raw.replace("\"version\":1","\"version\":2"),raw+"{}",raw.replaceFirst("\\{","{\"extra\":3,")))
            assertThrows(RuntimeException.class,()->s.receive(bad));
        assertThrows(Conflict.class,()->s.start(new Order(id,5,Fault.NONE)));
        assertEquals(1,s.pending().size());
    }
    @Test void concurrent()throws Exception{
        s.start(new Order(id,1,Fault.NONE));String raw=s.pending().getFirst();
        try(var pool=Executors.newFixedThreadPool(4)){
            List<Future<Boolean>> futures=new ArrayList<>();
            for(int i=0;i<20;i++)futures.add(pool.submit(()->s.receive(raw)));
            int count=0;for(var f:futures)if(f.get())count++;
            assertEquals(1,count);
        }
        assertEquals(2,s.events(id).size());
    }
    @Test void rollback(){
        s.start(new Order(id,1,Fault.NONE));String raw=s.pending().getFirst();
        s.db.execute("ALTER TABLE history ADD CONSTRAINT injected CHECK(idx=0)");
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class,()->s.receive(raw));
        assertEquals(0,s.db.queryForObject("SELECT count(*) FROM projection",Integer.class));
        s.db.execute("ALTER TABLE history DROP CONSTRAINT injected");
        assertTrue(s.receive(raw));
    }
    @Test void restart()throws Exception{
        var path=Files.createTempDirectory(Path.of("target"),"saga").resolve("data").toAbsolutePath();
        var ds=new DriverManagerDataSource("jdbc:h2:file:"+path+";DATABASE_TO_LOWER=TRUE");
        s=new Saga(ds);s.start(new Order(id,2,Fault.STOCK));
        String raw=s.pending().getFirst();s.receive(raw);
        s=new Saga(ds);
        assertFalse(s.receive(raw));s.ack(decode(raw).event());
        drain();assertEquals(3,s.replay(id));
    }
    @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="full",matches="true")
    void kafka()throws Exception{
        s.start(new Order(id,4,Fault.DISPATCH));
        try(var pipe=new Pipe()){for(int i=0;i<7;i++)assertEquals(1,pipe.pump(s));}
        assertTrue(s.pending().isEmpty());
        assertEquals("CANCELLED",s.list().getFirst().get("state"));
    }
    @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="full",matches="true")
    void bench()throws Exception{
        for(int i=0;i<200;i++)s.start(new Order(UUID.randomUUID(),3,Fault.DISPATCH));
        drain();
        var raw=new ArrayList<String>();raw.add("replay_ns");
        for(int i=0;i<110;i++){
            var key=(UUID)s.list().getFirst().get("id");
            long start=System.nanoTime();
            assertEquals(7,s.replay(key));
            long time=System.nanoTime()-start;
            if(i>=10)raw.add(Long.toString(time));
        }
        Files.write(Path.of("target/latency.csv"),raw);
    }
}
