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
