package flow;

import java.util.*;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class IncidentTest {
    final UUID id=UUID.randomUUID();
    final Saga saga=new Saga(new DriverManagerDataSource(
            "jdbc:h2:mem:"+id+";DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"));

    void start(){saga.start(new Saga.Order(id,4,Saga.Fault.DISPATCH));}
    void step(){
        var raw=saga.pending().getFirst();
        assertTrue(saga.receive(raw));
        saga.ack(Saga.decode(raw).event());
    }

    @Test void pendingAckAndCompensationPlan(){
        start();
        var raw=saga.pending().getFirst();
        saga.receive(raw);
        var before=saga.audit(id);
        assertTrue(before.reconciled());
        assertEquals(1,before.receipts());
        assertEquals(0,before.acknowledged());
        assertEquals(2,before.pending());
        saga.ack(Saga.decode(raw).event());
        step();step();step();
        var failed=saga.audit(id);
        assertEquals(List.of("REFUND","RELEASE","CANCEL"),failed.obligations());
        assertEquals(4,failed.expected().reserved());
        assertEquals(5000,failed.expected().paid());
        step();
        assertEquals(List.of("RELEASE","CANCEL"),saga.audit(id).obligations());
        step();step();
        var complete=saga.audit(id);
        assertTrue(complete.reconciled());
        assertTrue(complete.obligations().isEmpty());
        assertEquals(0,complete.expected().reserved());
        assertEquals(0,complete.expected().paid());
    }

    @Test void repairIsGuardedAndProjectionOnly(){
        start();step();step();
        saga.db.update("UPDATE projection SET reserved=99");
        var incident=saga.audit(id);
        assertTrue(incident.valid());
        assertFalse(incident.reconciled());
        assertThrows(Saga.Conflict.class,()->saga.replay(id,1));
        assertThrows(Saga.Conflict.class,()->saga.receive(saga.pending().getFirst()));
        assertEquals(2,saga.replay(id,2));
        assertTrue(saga.audit(id).reconciled());
        assertEquals(incident.timeline(),saga.audit(id).timeline());
        assertEquals(1,saga.pending().size());
        step();
        assertEquals(5000,saga.audit(id).expected().paid());
    }

    @Test void forgedFutureOrMissingReceiptBlocksRepair(){
        start();step();step();
        var original=saga.pending().getFirst();
        saga.db.update("UPDATE history SET body=? WHERE idx=2",original.replace("PAID","SHIPPED"));
        assertFalse(saga.audit(id).valid());
        assertThrows(Saga.Conflict.class,()->saga.replay(id));
        assertThrows(Saga.Conflict.class,()->saga.receive(saga.pending().getFirst()));
        saga.db.update("UPDATE history SET body=? WHERE idx=2",original);
        saga.db.update("DELETE FROM receipts WHERE event IN (SELECT event FROM history WHERE idx=0)");
        assertFalse(saga.audit(id).valid());
        assertThrows(Saga.Conflict.class,()->saga.replay(id));
    }

    @Test void rejectsCoercionAndDuplicateFields(){
        start();
        String raw=saga.pending().getFirst();
        for(String invalid:List.of("4.0","4.9","\"4\"","null","4,\"units\":4","true")){
            assertThrows(RuntimeException.class,()->Saga.decode(raw.replace("\"units\":4","\"units\":"+invalid)));
            assertThrows(RuntimeException.class,()->Saga.decodeOrder(
                    "{\"id\":\""+id+"\",\"fault\":\"NONE\",\"units\":"+invalid+"}"));
        }
    }

    @Test void queueBeyondBatch(){
        for(int i=0;i<61;i++)saga.start(new Saga.Order(UUID.randomUUID(),1,Saga.Fault.NONE));
        var page=saga.snapshot(50,50,"Online");
        assertEquals(61L,page.get("pending"));
        assertEquals(11,((List<?>)page.get("orders")).size());
        assertEquals(61,((Saga.Stats)page.get("stats")).active());
        assertThrows(IllegalArgumentException.class,()->saga.snapshot(-1,10,"Online"));
    }

    @Test void refundReceiptSurvivesRepairBeforeAcknowledgement() {
        start();
        for (int i = 0; i < 4; i++) step();
        var refund = saga.pending().getFirst();
        assertTrue(saga.receive(refund));
        var pending = saga.pending();
        assertEquals(2, pending.size());
        saga.db.update("UPDATE projection SET paid=5000");
        assertFalse(saga.audit(id).reconciled());

        assertEquals(5, saga.replay(id, 5));
        assertFalse(saga.receive(refund));
        assertEquals(pending, saga.pending());
        var repaired = saga.audit(id);
        assertTrue(repaired.reconciled());
        assertEquals(0, repaired.expected().paid());
        assertEquals(4, repaired.expected().reserved());
        assertEquals(List.of("RELEASE", "CANCEL"), repaired.obligations());

        saga.ack(Saga.decode(refund).event());
        step();
        step();
        assertTrue(saga.pending().isEmpty());
        assertEquals(7, saga.audit(id).receipts());
        assertTrue(saga.audit(id).reconciled());
    }

    @Test void aReceiptDoesNotAuthorizeDifferentUnits() {
        start();
        var raw = saga.pending().getFirst();
        var event = Saga.decode(raw);
        assertThrows(Saga.Conflict.class, () -> saga.ack(event.event()));
        assertTrue(saga.receive(raw));
        var pending = saga.pending();

        // Keep the event ID and position valid so only the payload differs.
        var changed = new Saga.Event(event.version(), event.event(), event.order(),
                event.position(), event.step(), event.units() + 1);
        var altered = Saga.JSON.writeValueAsString(changed);
        assertEquals(changed, Saga.decode(altered));
        assertThrows(Saga.Conflict.class, () -> saga.receive(altered));
        assertFalse(saga.receive(raw));
        assertEquals(pending, saga.pending());
        saga.ack(event.event());
        var report = saga.audit(id);
        assertEquals(1, report.receipts());
        assertEquals(1, report.acknowledged());
        assertTrue(report.reconciled());
    }
}
