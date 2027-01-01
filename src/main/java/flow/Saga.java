package flow;

import java.util.*;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.DeserializationFeature;

final class Saga {
    enum Fault { NONE, STOCK, PAYMENT, DISPATCH }
    enum Step { CREATED,RESERVED,STOCK_DENIED,PAID,PAYMENT_DENIED,DISPATCH_FAILED,REFUNDED,RELEASED,SHIPPED,CANCELLED }
    record Order(UUID id,int units,Fault fault){
        Order{if(id==null||units<1||units>100||fault==null)throw new IllegalArgumentException();}
    }
    record Event(int version,UUID event,UUID order,int position,Step step,int units){
        Event{if(version!=1||event==null||order==null||position<0||position>12||step==null||units<1||units>100)
            throw new IllegalArgumentException("Invalid v1 event");}
    }
    static final class Conflict extends RuntimeException {}
    static final JsonMapper JSON=JsonMapper.builder().enable(tools.jackson.core.StreamReadFeature.STRICT_DUPLICATE_DETECTION)
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private static String text(tools.jackson.databind.JsonNode node,String name){
        var value=node.path(name);
        if(!value.isString())throw new IllegalArgumentException("Expected string");
        return value.asString();
    }
    private static UUID uuid(tools.jackson.databind.JsonNode node,String name){
        String value=text(node,name);
        UUID parsed=UUID.fromString(value);
        if(!parsed.toString().equalsIgnoreCase(value))throw new IllegalArgumentException("Invalid UUID");
        return parsed;
    }
    private static int number(tools.jackson.databind.JsonNode node,String name){
        var value=node.path(name);
        if(!value.isIntegralNumber())throw new IllegalArgumentException("Expected integer");
        return Integer.parseInt(value.toString());
    }
    static Event decode(String body){
        var node=JSON.readTree(body);
        if(!node.isObject()||node.size()!=6)throw new IllegalArgumentException("Invalid event fields");
        return new Event(number(node,"version"),uuid(node,"event"),uuid(node,"order"),number(node,"position"),
                Step.valueOf(text(node,"step")),number(node,"units"));
    }
    static Order decodeOrder(String body){
        var node=JSON.readTree(body);
        if(!node.isObject()||node.size()!=3)throw new IllegalArgumentException("Invalid order fields");
        return new Order(uuid(node,"id"),number(node,"units"),Fault.valueOf(text(node,"fault")));
    }
    final JdbcTemplate db;
    final TransactionTemplate tx;
    Saga(DataSource ds){
        Registry.verify(Pipe.TOPIC,Event.class);
        db=new JdbcTemplate(ds);
        tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
        tx.setTimeout(5);
        db.execute("""
            CREATE TABLE IF NOT EXISTS orders(id uuid primary key,units int not null,fault varchar not null,
                created timestamp default current_timestamp);
            CREATE TABLE IF NOT EXISTS history(seq bigint generated always as identity, event uuid primary key,
                saga uuid references orders(id),idx int not null, body varchar not null,
                acknowledged boolean default false,unique(saga,idx));
            CREATE TABLE IF NOT EXISTS receipts(event uuid primary key references history(event),done timestamp default current_timestamp);
            CREATE TABLE IF NOT EXISTS delivery_hold(
                event uuid primary key references history(event),reason varchar not null);
            CREATE TABLE IF NOT EXISTS projection(saga uuid primary key references orders(id),
                idx int not null,state varchar not null,reserved int not null,paid int not null);
            CREATE INDEX IF NOT EXISTS queue_by_seq ON history(acknowledged,seq);
            CREATE INDEX IF NOT EXISTS order_created ON orders(created,id);
            """);
    }
    private void emit(UUID id,int pos,Step step,int units){
        Event e=new Event(1,UUID.randomUUID(),id,pos,step,units);
        db.update("INSERT INTO history(event,saga,idx,body) VALUES(?,?,?,?)",e.event,id,pos,JSON.writeValueAsString(e));
    }
    synchronized void start(Order order){
        tx.executeWithoutResult(s->{
            if(db.queryForObject("SELECT count(*) FROM orders WHERE id=?",Integer.class,order.id)>0){
                if(db.queryForObject("SELECT count(*) FROM orders WHERE id=? AND fault=? AND units=?",Integer.class,
                    order.id,order.fault.name(),order.units)==0)throw new Conflict();
                return;
            }
            db.update("INSERT INTO orders(id,units,fault) VALUES(?,?,?)",order.id,order.units,order.fault.name());
            emit(order.id,0,Step.CREATED,order.units);
        });
    }
    static Step next(Step current,Fault fault){
        return switch(current){
            case CREATED -> fault==Fault.STOCK?Step.STOCK_DENIED:Step.RESERVED;
            case RESERVED -> fault==Fault.PAYMENT?Step.PAYMENT_DENIED:Step.PAID;
            case PAID -> fault==Fault.DISPATCH?Step.DISPATCH_FAILED:Step.SHIPPED;
            case DISPATCH_FAILED -> Step.REFUNDED;
            case PAYMENT_DENIED,REFUNDED -> Step.RELEASED;
            case STOCK_DENIED,RELEASED -> Step.CANCELLED;
            case CANCELLED,SHIPPED -> null;
        };
    }
    private void project(Event e){
        int reserved=switch(e.step){
            case RESERVED,PAYMENT_DENIED,PAID,DISPATCH_FAILED,REFUNDED -> e.units;
            default -> 0;
        };
        int paid=switch(e.step){
            case PAID,DISPATCH_FAILED,SHIPPED -> e.units*1250;
            default -> 0;
        };
        db.update("MERGE INTO projection(saga,idx,state,reserved,paid) KEY(saga) VALUES(?,?,?,?,?)",
            e.order,e.position,e.step.name(),reserved,paid);
    }
    synchronized boolean receive(String raw){
        var e=decode(raw);
        return tx.execute(s->{
            if(db.queryForObject("SELECT count(*) FROM history WHERE event=? AND body=? AND saga=? AND idx=?",Integer.class,e.event,raw,e.order,e.position)!=1)
                throw new Conflict();
            if(db.queryForObject("SELECT count(*) FROM receipts WHERE event=?",Integer.class,e.event)>0)return false;
            var incident=Incident.inspect(db,e.order);
            if(!incident.reconciled() || e.position!=incident.receipts())throw new Conflict();
            db.update("INSERT INTO receipts(event) VALUES(?)",e.event);
            project(e);
            Step next=next(e.step,incident.fault());
            if(next!=null)emit(e.order,e.position+1,next,e.units);
            return true;
        });
    }
    List<String> pending(){
        return db.queryForList("SELECT body FROM history WHERE acknowledged=false ORDER BY seq LIMIT 50",String.class);
    }
    record Delivery(UUID id, UUID order, int position, String body) {}

    // Pick only the oldest unacknowledged step per order. A committed receipt
    // can coexist with its pending successor after an interrupted acknowledgment.
    List<Delivery> ready(){
        return db.query("""
            SELECT h.event,h.saga,h.idx,h.body FROM history h
            WHERE h.acknowledged=false
              AND NOT EXISTS (SELECT 1 FROM delivery_hold d WHERE d.event=h.event)
              AND NOT EXISTS (SELECT 1 FROM history p
                  WHERE p.saga=h.saga AND p.acknowledged=false AND p.idx<h.idx)
            ORDER BY h.seq LIMIT 50
            """,(r,i)->new Delivery(r.getObject(1,UUID.class),r.getObject(2,UUID.class),
                                    r.getInt(3),r.getString(4)));
    }
    void hold(UUID event,String reason){
        db.update("MERGE INTO delivery_hold(event,reason) KEY(event) VALUES(?,?)",event,reason);
    }
    int heldCount(){
        return db.queryForObject("SELECT count(*) FROM delivery_hold",Integer.class);
    }
    synchronized void resume(UUID order,UUID event){
        tx.executeWithoutResult(s->{
            // A retry may release the hold, never edit history or skip a step.
            if(!Incident.inspect(db,order).reconciled() ||
                db.update("""
                    DELETE FROM delivery_hold WHERE event=? AND EXISTS
                    (SELECT 1 FROM history WHERE event=? AND saga=? AND acknowledged=false)
                    """,event,event,order)!=1)throw new Conflict();
        });
    }
    synchronized void ack(UUID event){
        if(db.update("UPDATE history SET acknowledged=true WHERE event=? AND EXISTS(SELECT 1 FROM receipts WHERE event=?)",event,event)!=1)
            throw new Conflict();
    }
    private TransactionTemplate read(){
        var read=new TransactionTemplate(tx.getTransactionManager());
        read.setReadOnly(true);
        read.setIsolationLevel(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
        return read;
    }
    Incident.Report audit(UUID id){return read().execute(t->Incident.inspect(db,id));}

    int replay(UUID id){return replay(id,null);}
    synchronized int replay(UUID id,Integer expectedReceipts){
        return tx.execute(s->{
            var report=Incident.inspect(db,id);
            if(!report.valid() || report.receipts()==0 ||
                    expectedReceipts!=null && report.receipts()!=expectedReceipts)throw new Conflict();
            var expected=report.expected();
            db.update("MERGE INTO projection(saga,idx,state,reserved,paid) KEY(saga) VALUES(?,?,?,?,?)",
                    id,expected.position(),expected.state(),expected.reserved(),expected.paid());
            return report.receipts();
        });
    }

    List<Map<String,Object>> list(){return page(0,50);}
    private List<Map<String,Object>> page(int offset,int limit){
        return db.queryForList("""
            SELECT o.id,o.units,o.fault,p.state,p.reserved,p.paid FROM orders o LEFT JOIN projection p ON o.id=p.saga
            ORDER BY o.created DESC,o.id LIMIT ? OFFSET ?
            """,limit,offset);
    }
    record Stats(long orders,long active,long shipped,long cancelled,long events,
                 long receipts,long acknowledged,long pending){}
    Map<String,Object> snapshot(int offset,int limit,String broker){
        if(offset<0 || limit<1 || limit>100)throw new IllegalArgumentException();
        return read().execute(t->{
            var counts=db.queryForObject("""
                  SELECT (SELECT count(*) FROM orders),
                         (SELECT count(*) FROM projection WHERE state='SHIPPED'),
                         (SELECT count(*) FROM projection WHERE state='CANCELLED'),
                         (SELECT count(*) FROM history),
                         (SELECT count(*) FROM receipts),
                         (SELECT count(*) FROM history WHERE acknowledged=true)
                  """,(r,i)->new Stats(r.getLong(1),r.getLong(1)-r.getLong(2)-r.getLong(3),
                         r.getLong(2),r.getLong(3),r.getLong(4),r.getLong(5),r.getLong(6),r.getLong(4)-r.getLong(6)));
            var held=db.queryForList("""
                SELECT h.saga,h.event,h.idx,d.reason FROM delivery_hold d JOIN history h ON h.event=d.event
                ORDER BY h.seq LIMIT 50
                """);
            return Map.of("orders",page(offset,limit),"broker",broker,"stats",counts,"pending",counts.pending(),
                          "held",held,"heldCount",heldCount());
        });
    }
    List<Event> events(UUID id){
        return db.query("SELECT body FROM history WHERE saga=? ORDER BY idx",(r,n)->decode(r.getString(1)),id);
    }
}


