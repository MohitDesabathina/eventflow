package flow;
import java.util.*;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

final class Pipe implements AutoCloseable {
    static final String TOPIC="orders.v1";
    final EmbeddedKafkaKraftBroker broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
    final KafkaProducer<String,String> producer;
    final KafkaConsumer<String,String> reader;
    final TopicPartition partition=new TopicPartition(TOPIC,0);
    Pipe(){
        broker.afterPropertiesSet();
        var servers=broker.getBrokersAsString();
        producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all","max.block.ms",5000,"enable.idempotence",true),
            new StringSerializer(),new StringSerializer());
        reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false),
            new StringDeserializer(),new StringDeserializer());
        reader.assign(List.of(partition));
    }
    static boolean matches(ConsumerRecord<String,String> record, long offset, Saga.Event event, String raw) {
        if (!TOPIC.equals(record.topic()) || record.partition()!=0 || record.offset()<0)
            throw new Saga.Conflict();
        if (record.offset()<offset) return false; // unrelated, interleaved producer
        if (record.offset()!=offset || !event.order().toString().equals(record.key()) ||
                !raw.equals(record.value())) throw new Saga.Conflict();
        return true;
    }

    static List<Saga.Delivery> batch(Saga store) {
        var rows = new ArrayList<Saga.Delivery>();
        for (var row : store.ready()) {
            Saga.Event event;
            try {
                event = Saga.decode(row.body());
            } catch (IllegalArgumentException | tools.jackson.core.JacksonException invalid) {
                store.hold(row.id(),"INVALID_BODY");
                continue;
            }
            // Never trust the payload to identify the order to isolate.
            if (!event.event().equals(row.id()) || !event.order().equals(row.order())
                    || event.position()!=row.position()) {
                store.hold(row.id(),"IDENTITY_MISMATCH");
                continue;
            }
            rows.add(row);
        }
        return rows;
    }

    synchronized int pump(Saga store) throws Exception {
        var rows = batch(store);
        if (rows.isEmpty()) return 0;
        var sends = new ArrayList<Future<RecordMetadata>>(rows.size());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (int i=0; i<rows.size(); i++) {
            if (System.nanoTime()-deadline>=0) throw new TimeoutException("Publish timeout");
            var row = rows.get(i);
            sends.add(producer.send(new ProducerRecord<>(TOPIC,partition.partition(),row.order().toString(),row.body())));
        }
        long previous = -1;
        long[] offsets = new long[rows.size()];
        for (int i=0; i<sends.size(); i++) {
            var ack = sends.get(i).get(deadline-System.nanoTime(),TimeUnit.NANOSECONDS);
            if (!TOPIC.equals(ack.topic()) || ack.partition()!=partition.partition() || ack.offset()<=previous)
                throw new Saga.Conflict();
            offsets[i] = previous = ack.offset();
        }

        reader.seek(partition,offsets[0]);
        long remaining = TimeUnit.SECONDS.toNanos(5);
        int next = 0;
        int acknowledged = 0;
        while (next<rows.size()) {
            if (remaining<=0) throw new TimeoutException("Broker receipt timeout");
            long t = System.nanoTime();
            var polled = reader.poll(Duration.ofNanos(Math.min(remaining,TimeUnit.MILLISECONDS.toNanos(500))));
            remaining -= System.nanoTime()-t;
            for (var record : polled.records(partition)) {
                var row = rows.get(next);
                if (!matches(record,offsets[next],Saga.decode(row.body()),row.body())) continue;
                // If receive committed before ack failed, receipt deduplication
                // makes redelivery safe. Never acknowledge an unverified suffix.
                try {
                    store.receive(record.value());
                    store.ack(row.id());
                    acknowledged++;
                } catch (Saga.Conflict conflict) {
                    // A bad transition belongs to this order. Transport and
                    // database failures still abort the batch for a later retry.
                    store.hold(row.id(),"STATE_CONFLICT");
                }
                if (++next==rows.size()) break;
            }
        }
        return acknowledged;
    }
    public synchronized void close(){
        try{reader.close();}finally{try{producer.close();}finally{broker.destroy();}}
    }
}
