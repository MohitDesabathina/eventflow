package flow;

import java.util.*;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;

class PipeBatchTest {
    @Test void holdsSurviveReopenAndCannotBeBypassedByASuccessor() {
        var ds = new DriverManagerDataSource(
                "jdbc:h2:mem:"+UUID.randomUUID()+";DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        var store = new Saga(ds);
        var id = UUID.randomUUID();
        store.start(new Saga.Order(id,3,Saga.Fault.STOCK));
        var first = store.ready().getFirst();
        assertTrue(store.receive(first.body()));
        assertEquals(2,store.pending().size());
        store.db.update("UPDATE history SET body='{' WHERE event=?",first.id());
        var healthy = UUID.randomUUID();
        store.start(new Saga.Order(healthy,2,Saga.Fault.NONE));
        var batch = Pipe.batch(store);
        assertEquals(List.of(healthy),batch.stream().map(Saga.Delivery::order).toList());
        assertEquals(1,store.heldCount());
        assertEquals(3,store.pending().size());

        var reopened = new Saga(ds);
        assertEquals(batch,reopened.ready());
        assertThrows(Saga.Conflict.class,()->reopened.resume(id,first.id()));
        // Simulate restoration from a verified copy. Resume itself never edits the body.
        reopened.db.update("UPDATE history SET body=? WHERE event=?",first.body(),first.id());
        assertThrows(Saga.Conflict.class,()->reopened.resume(healthy,first.id()));
        reopened.resume(id,first.id());
        assertEquals(first,reopened.ready().getFirst());
        assertFalse(reopened.receive(first.body()));
        reopened.ack(first.id());
        assertEquals(1,reopened.ready().getFirst().position());
        assertEquals(0,reopened.heldCount());
    }

    @Test void invalidPageDoesNotStarveLaterOrders() {
        var store = orders(51);
        var first = store.ready().getFirst();
        store.db.update("UPDATE history SET body='{}' WHERE seq<=50");
        assertTrue(Pipe.batch(store).isEmpty());
        assertEquals(50,store.heldCount());
        var next = Pipe.batch(store);
        assertEquals(1,next.size());
        assertNotEquals(first.order(),next.getFirst().order());
        assertTrue(store.receive(next.getFirst().body()));
        store.ack(next.getFirst().id());
        assertEquals(1,store.ready().getFirst().position());
    }

    @Test @EnabledIfSystemProperty(named="full",matches="true")
    void conflictingOrderDoesNotStopOtherKafkaDeliveries() throws Exception {
        var store = orders(2);
        var bad = store.ready().getFirst();
        var good = store.ready().getLast();
        var event = Saga.decode(bad.body());
        var changed = new Saga.Event(event.version(), event.event(), event.order(),
                event.position(), event.step(), event.units()+1);
        store.db.update("UPDATE history SET body=? WHERE event=?",Saga.JSON.writeValueAsString(changed),bad.id());
        try(var pipe=new Pipe()){
            assertEquals(1,pipe.pump(store));
            assertEquals(1,store.heldCount());
            assertEquals(0,store.audit(bad.order()).receipts());
            assertEquals(1,pipe.pump(store));
            assertEquals(1,pipe.pump(store));
            assertEquals(0,pipe.pump(store));
            assertEquals(3,store.audit(good.order()).acknowledged());
            assertEquals(List.of(changed),store.pending().stream().map(Saga::decode).toList());
        }
    }

    private static Saga orders(int count) {
        var s = new Saga(new DriverManagerDataSource(
                "jdbc:h2:mem:"+UUID.randomUUID()+";DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"));
        for (int i=0;i<count;i++) s.start(new Saga.Order(UUID.randomUUID(),3,Saga.Fault.STOCK));
        return s;
    }

    @Test void verifiesPartitionOffsetKeyAndPayload() {
        var raw=orders(1).pending().getFirst();
        var event=Saga.decode(raw);
        var key=event.order().toString();
        assertTrue(Pipe.matches(new ConsumerRecord<>(Pipe.TOPIC,0,10,key,raw),10,event,raw));
        assertFalse(Pipe.matches(new ConsumerRecord<>(Pipe.TOPIC,0,9,key,raw),10,event,raw));
        for (var bad:List.of(new ConsumerRecord<>(Pipe.TOPIC,0,10,"wrong",raw),
                new ConsumerRecord<>(Pipe.TOPIC,0,10,key,"wrong"),
                new ConsumerRecord<>(Pipe.TOPIC,0,11,key,raw),
                new ConsumerRecord<>(Pipe.TOPIC,1,10,key,raw)))
            assertThrows(Saga.Conflict.class,()->Pipe.matches(bad,10,event,raw));
    }

    private static void sequential(Pipe pipe,Saga store)throws Exception {
        for (String raw:store.pending()) {
            var e=Saga.decode(raw);
            String key=e.order().toString();
            long offset=pipe.producer.send(new ProducerRecord<>(Pipe.TOPIC,0,key,raw)).get(10,TimeUnit.SECONDS).offset();
            pipe.reader.seek(pipe.partition,offset);
            boolean received=false;
            for (int i=0;i<10&&!received;i++) {
                for (var record:pipe.reader.poll(Duration.ofMillis(500))) {
                    if (!Pipe.matches(record,offset,e,raw)) continue;
                    store.receive(raw);
                    store.ack(e.event());
                    received=true;
                    break;
                }
            }
            assertTrue(received);
        }
    }

    @Test @EnabledIfSystemProperty(named="full",matches="true")
    void batchTimingAndLostAcknowledgement()throws Exception {
        try (var pipe=new Pipe()) {
            var warm=orders(2);
            pipe.pump(warm);
            var old=orders(50);
            var current=orders(50);
            long start=System.nanoTime();
            sequential(pipe,old);
            long baseline=System.nanoTime()-start;
            start=System.nanoTime();
            assertEquals(50,pipe.pump(current));
            long batched=System.nanoTime()-start;
            System.out.printf(Locale.ROOT,"Kafka 50 saga transitions sequential=%.3f ms batched=%.3f ms%n",
                    baseline/1e6,batched/1e6);
            for (var store:List.of(old,current)) {
                assertEquals(50,store.db.queryForObject("SELECT count(*) FROM receipts",Integer.class));
                assertEquals(50,store.pending().size());
            }
            // The receipt committed but publication was not acknowledged.
            String lost=current.pending().getFirst();
            assertTrue(current.receive(lost));
            assertEquals(50,pipe.pump(current));
            assertEquals(50,pipe.pump(current));
            assertEquals(0,pipe.pump(current));
            assertEquals(150,current.db.queryForObject("SELECT count(*) FROM receipts",Integer.class));
            assertEquals(150,current.db.queryForObject("SELECT count(*) FROM history",Integer.class));
            assertEquals(50,current.db.queryForObject(
                    "SELECT count(*) FROM projection WHERE state='CANCELLED' AND reserved=0 AND paid=0",Integer.class));
        }
    }
}
