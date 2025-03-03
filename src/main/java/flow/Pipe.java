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

    synchronized int pump(Saga store) throws Exception {
        var rows = store.pending(); // bounded by the outbox query
        if (rows.isEmpty()) return 0;
        var events = rows.stream().map(Saga::decode).toList();
        var sends = new ArrayList<Future<RecordMetadata>>(rows.size());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (int i=0; i<rows.size(); i++) {
            if (System.nanoTime()-deadline>=0) throw new TimeoutException("Publish timeout");
            String key = events.get(i).order().toString();
            sends.add(producer.send(new ProducerRecord<>(TOPIC,partition.partition(),key,rows.get(i))));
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
        while (next<rows.size()) {
            if (remaining<=0) throw new TimeoutException("Broker receipt timeout");
            long t = System.nanoTime();
            var polled = reader.poll(Duration.ofNanos(Math.min(remaining,TimeUnit.MILLISECONDS.toNanos(500))));
            remaining -= System.nanoTime()-t;
            for (var record : polled.records(partition)) {
                var event = events.get(next);
                if (!matches(record,offsets[next],event,rows.get(next))) continue;
                // If receive committed before ack failed, receipt deduplication
                // makes redelivery safe. Never acknowledge an unverified suffix.
                store.receive(record.value());
                store.ack(event.event());
                if (++next==rows.size()) break;
            }
        }
        return next;
    }
    public synchronized void close(){
        try{reader.close();}finally{try{producer.close();}finally{broker.destroy();}}
    }
}
