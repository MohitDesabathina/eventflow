# Delivery and replay
A single local orchestrator owns a file-backed H2 database. Order creation and each nonterminal transition atomically enqueue the next event. The event body stays fixed while the acknowledgment flag can change. The publisher sends unacknowledged rows and reads the corresponding Kafka partition offset. Consumer effects, event ID receipt, projection and next command commit together. An interrupted acknowledgment can repeat delivery. Existing receipts suppress repeated effects. Kafka is an ephemeral transport, not the recovery log.

Replaying validates stored step order against the fault policy and rebuilds only the projection in one transaction. Fixed registry subjects reject field/type changes and unknown versions. State values represent synthetic side effects. No cross-service guarantees. Windows Kafka testkit can leave locked checkpoint files after shutdown.

## Isolating an invalid delivery

Each pass selects at most 50 orders and only the oldest unacknowledged step of each. A malformed body or mismatched event identity is held before publication. A state conflict during receipt handling also places that event on hold. The H2 delivery_hold table stores the event ID and reason. The history row stays unacknowledged, which keeps later steps of that order behind it. Unrelated orders remain eligible, even when a whole batch is held. A transport error or database outage still interrupts the batch.

GET /api returns heldCount and up to 50 held rows. Inspect GET /api/{id}/audit. If the projection alone is damaged, rebuild it from valid receipts. If history is damaged, preserve the database and restore a verified offline copy in a separate folder. POST /api/{id}/resume/{event} with X-Lab set to local releases a hold only for a matching pending event with a valid, reconciled order. It does not change the event body or acknowledge delivery.

## Lost acknowledgment during compensation

With the dispatch fault selected, the order follows `CREATED → RESERVED → PAID → DISPATCH_FAILED → REFUNDED → RELEASED → CANCELLED`. The refund clears the paid amount while stock stays reserved until the next step.

```mermaid
sequenceDiagram
    participant P as Pipe
    participant K as Embedded Kafka
    participant S as Saga
    participant D as H2
    P->>K: Publish REFUNDED on partition 0
    K-->>P: Read back at the assigned offset
    P->>S: Receive verified event
    S->>D: Commit receipt, projection and RELEASED history row
    Note over P,D: Process stops before the acknowledgment update
    P->>K: Republish unacknowledged REFUNDED after restart
    K-->>P: Read back at the new offset
    P->>S: Receive same event ID and body
    S->>D: Validate history and find existing receipt
    S-->>P: Skip repeated effects
    P->>S: Acknowledge event
    S->>D: Mark history row acknowledged
```

[Pipe](src/main/java/flow/Pipe.java) checks the topic, partition, offset, order key and payload. [Saga](src/main/java/flow/Saga.java) checks the stored event before accepting a duplicate. Rebuilding a projection uses the validated receipt prefix, leaves pending delivery intact and sends no Kafka records. A stale receipt count or broken chain blocks repair.
