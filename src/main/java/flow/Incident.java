package flow;

import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import static flow.Saga.*;

/** Validate the immutable causal paths. Use incremental effects rather than the projection's state lookup. */
final class Incident {
    record Balance(int position,String state,int reserved,int paid) {}
    record Line(int position,UUID event,String step,boolean receipt,boolean acknowledged,int reserved,int paid) {}
    record Report(UUID id,int units,Fault fault,boolean valid,boolean reconciled,List<String> issues,
                  int receipts,int acknowledged,int pending,Balance actual,Balance expected,
                  List<String> obligations,List<Line> timeline) {}
    private static final Balance EMPTY=new Balance(-1,"WAITING",0,0);

    static List<String> obligations(String state){
        return switch(state){
            case "DISPATCH_FAILED" -> List.of("REFUND","RELEASE","CANCEL");
            case "PAYMENT_DENIED","REFUNDED" -> List.of("RELEASE","CANCEL");
            case "STOCK_DENIED","RELEASED" -> List.of("CANCEL");
            default -> List.of();
        };
    }

    static Report inspect(JdbcTemplate db, UUID id){
        var data=db.queryForList("""
            SELECT o.units,o.fault,p.idx AS projected,p.state,p.reserved,p.paid,
                   h.idx,h.event,h.body,h.acknowledged,r.event AS receipt
            FROM orders o LEFT JOIN projection p ON p.saga=o.id
            LEFT JOIN history h ON h.saga=o.id LEFT JOIN receipts r ON r.event=h.event
            WHERE o.id=? ORDER BY h.idx
            """,id);
        if(data.isEmpty())throw new Conflict();
        var first=data.getFirst();
        var units=(int)first.get("units");
        var fault=Fault.valueOf((String)first.get("fault"));
        Balance actual=first.get("projected")==null?EMPTY:
                new Balance((int)first.get("projected"),(String)first.get("state"),
                        (int)first.get("reserved"),(int)first.get("paid"));
        var issues=new ArrayList<String>();
        var timeline=new ArrayList<Line>();
        int receipts=0,acknowledged=0;
        boolean waiting=false;
        Balance expected=EMPTY;
        Step required=Step.CREATED;
        for(var row:data){
            if(row.get("idx")==null)break;
            int idx=(int)row.get("idx");
            UUID event=(UUID)row.get("event");
            boolean receipt=row.get("receipt")!=null;
            boolean ack=Boolean.TRUE.equals(row.get("acknowledged"));
            if(ack)acknowledged++;
            if(receipt)receipts++;
            if(ack&&!receipt)issues.add("Acknowledgment without receipt at "+idx);
            if(waiting)issues.add("Later event after unconsumed position at "+idx);
            if(!receipt)waiting=true;
            Event item;
            try{
                item=decode((String)row.get("body"));
            }catch(IllegalArgumentException|tools.jackson.core.JacksonException ex){
                issues.add("Invalid v1 body at "+idx);
                timeline.add(new Line(idx,event,"INVALID",receipt,ack,expected.reserved,expected.paid));
                continue;
            }
            if(idx!=timeline.size() || item.position()!=idx || !event.equals(item.event()) ||
                    !id.equals(item.order()) || item.units()!=units || item.step()!=required)
                issues.add("Causal mismatch at "+idx);
            if(receipt && issues.isEmpty()){
                int reserved=expected.reserved+switch(item.step()){
                    case RESERVED -> units;
                    case SHIPPED,RELEASED -> -units;
                    default -> 0;
                };
                int paid=expected.paid+switch(item.step()){
                    case PAID -> units*1250;
                    case REFUNDED -> -units*1250;
                    default -> 0;
                };
                expected=new Balance(idx,item.step().name(),reserved,paid);
                required=next(item.step(),fault);
            }
            timeline.add(new Line(idx,event,item.step().name(),receipt,ack,expected.reserved,expected.paid));
        }
        if(!waiting && required!=null)issues.add("Missing successor "+required);
        boolean valid=issues.isEmpty();
        boolean reconciled=valid && actual.equals(expected);
        if(valid && !reconciled)issues.add("Projection differs from received events");
        return new Report(id,units,fault,valid,reconciled,List.copyOf(issues),receipts,acknowledged,
                timeline.size()-acknowledged,actual,expected,valid?obligations(expected.state):List.of(),
                List.copyOf(timeline));
    }
}
