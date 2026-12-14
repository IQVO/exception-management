# ADR 0021: the consumers wait for their topic before joining their group

- Status: Accepted (2026-12-14). Narrows nothing and changes no contract: the topics, the groups, the CloudEvents envelope,
  the dead-letter topics and the environment contract are as they were. It corrects a claim of ADR 0010 (a consumed topic
  that does not exist yet is "retried by the reader"; see the status note on its index row, the ADR body is unchanged).

## Context

Thirteen domain consumers and one analytics consumer are kafka-go GROUP consumers, each reading ONE topic through ONE reader:

| Consumer (constructor) | Process | Topic | Group (env) |
| --- | --- | --- | --- |
| fulfillment `NewFulfillmentExceptionsConsumer` | `cmd/api` | `warehouse.fulfillment.events` | `FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP` |
| work planning `NewWorkPlanningExceptionsConsumer` | `cmd/api` | `warehouse.work-planning.events` | `WORK_PLANNING_EXCEPTIONS_CONSUMER_GROUP` |
| network fulfillment `NewNetworkFulfillmentExceptionsConsumer` | `cmd/api` | `warehouse.network-fulfillment.events` | `NETWORK_FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP` |
| inventory `NewInventoryExceptionsConsumer` | `cmd/api` | `warehouse.inventory.events` | `INVENTORY_EXCEPTIONS_CONSUMER_GROUP` |
| held stock `NewHeldStockConsumer` | `cmd/api` | `warehouse.inventory.events` | `HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP` |
| returns `NewReturnsExceptionsConsumer` | `cmd/api` | `warehouse.returns-processing.events` | `RETURNS_EXCEPTIONS_CONSUMER_GROUP` |
| carton discrepancy `NewCartonDiscrepancyConsumer` | `cmd/api` | `warehouse.inbound-receiving.events` | `CARTON_DISCREPANCY_CONSUMER_GROUP` |
| yard `NewYardExceptionsConsumer` | `cmd/api` | `warehouse.yard-management.events` | `YARD_MANAGEMENT_EXCEPTIONS_CONSUMER_GROUP` |
| dock scheduling `NewDockSchedulingExceptionsConsumer` | `cmd/api` | `warehouse.dock-scheduling.events` | `DOCK_SCHEDULING_EXCEPTIONS_CONSUMER_GROUP` |
| outbound shipping `NewOutboundShippingExceptionsConsumer` | `cmd/api` | `warehouse.outbound-shipping.events` | `OUTBOUND_SHIPPING_EXCEPTIONS_CONSUMER_GROUP` |
| order correlation `NewOrderCorrelationConsumer` | `cmd/api` | `warehouse.order-management.events` | `ORDER_CORRELATION_CONSUMER_GROUP` |
| material flow control `NewMaterialFlowControlExceptionsConsumer` (opt-in, ADR 0016) | `cmd/api` | `warehouse.material-flow-control.events` | the MFC group |
| asrs control `NewAsrsControlExceptionsConsumer` | `cmd/api` | `warehouse.asrs-control.events` | `ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP` |
| analytics `NewAnalyticsConsumer` | `cmd/exceptions-projector` | `warehouse.exception-management.analytics` | the projector group |

Fleet convention: the producing writer creates its topic, this service never does. On a fresh cluster with
`auto.create.topics.enable=false` a consumer can therefore start before its topic exists (the producing context has not
published its first event; for the analytics consumer, this service's own relay has not).

Verified for this decision on kafka-go v0.4.51 and `confluentinc/confluent-local:7.6.1` with
`auto.create.topics.enable=false`:

- `kafkago.NewReader` starts the consumer-group join at **construction**, not at the first fetch. (The comment on
  `readerConfig` said construction does not dial the broker and that a missing topic "never blocks startup", which is
  true and beside the point: the join is what matters, and it starts there.)
- kafka-go's group leader tolerates a missing topic and returns a generation with **empty assignments**.
- `WatchPartitionChanges` is off by default (and on these readers), so nothing triggers a rebalance when the topic later
  appears: the heartbeat keeps the empty generation alive and the consumer stays silent until the process restarts. Cases
  are never opened although the topic fills up. The `ErrorLogger` of the readers (`kafka reader error; retrying`) does not
  fire for this: the join succeeds, it just assigns nothing.

The red-first test, `TestConsumersPickUpTopicsCreatedAfterStart`
(`internal/adapters/inbound/kafka/topic_wait_integration_test.go`), covers one consumer of each of the two sites and
reproduces it on unmodified `develop`: both start before their topic exists, the topics are created and one valid event
published to each 3 s later, and neither consumer applies its event.

The failure on `develop`:

```text
topic_wait_integration_test.go:86: outbound-shipping consumer picked its topic up after it appeared: not processed within 60s
topic_wait_integration_test.go:86: analytics consumer picked its topic up after it appeared: not processed within 60s
--- FAIL: TestConsumersPickUpTopicsCreatedAfterStart (115.49s)
```

Two near-misses hide the defect on other setups:

- On a broker with `auto.create.topics.enable=true` (the shared `kafkatest` broker of the other integration tests) the
  consumer's own offset/metadata round trips create the topic, so the missing-topic window never exists.
- On a fresh cluster the FIRST group join fails for several seconds with `Group Coordinator Not Available` while the
  internal offsets topic bootstraps; a topic appearing inside that window beats the first successful join. The test
  therefore uses its own broker with auto-creation off and bootstraps the group coordinator with a throwaway group first.

### Which `NewReader` sites are sites

| Site | Joins a group? | Decision |
| --- | --- | --- |
| `internal/adapters/inbound/kafka/consumer.go` `newConsumer` (called by the thirteen domain constructors and their `...ForTopic` variants) | yes (`GroupID`) | wait + lazy reader: one site, thirteen consumers |
| `internal/adapters/inbound/kafka/analytics_consumer.go` `NewAnalyticsConsumer` | yes (`GroupID`, `StartOffset: FirstOffset`) | wait + lazy reader |
| `internal/testing/kafkatest/kafkatest.go` `ReadN` | no: `Partition: 0`, no `GroupID` | test helper, not a site |

`analyticsstore.NewReader` hits are Postgres report readers, unrelated to Kafka. A unit test
(`TestNoConstructorJoinsBeforeRun`) builds every production constructor and asserts none builds a reader before `Run`.

## Decision

1. `Consumer.Run` waits before its group joins: a `topicWait` polls the broker metadata (`kafkago.Client.Metadata` with the
   explicit topic) until the consumer's topic exists with a leader. The consumers run in separate goroutines, so one
   missing topic never holds back another.
2. The reader is built **after** the wait (`lazyReader`), once, from the same reader configuration as before (`readerConfig`
   plus the `ErrorLogger` of every consumer and the analytics consumer's earliest `StartOffset`). `newConsumer` and
   `NewAnalyticsConsumer` no longer call `kafkago.NewReader`. A `Reader` injected on the struct (unit tests) is used
   as-is. `Close` before `Run`, or during the wait, releases no reader and returns nil.
3. Wait semantics: capped exponential backoff (250 ms doubling to 5 s), **no upper bound**, one INFO log per ~10 s naming
   the missing topic, and a cancelled context ends the wait. `Run` then returns the context error, the same answer the
   consume loop gives when it is cancelled (`startInbound` already treats a cancellation as the stop and anything else as a
   death). A probe error (broker down at boot) is retried exactly like a missing topic.
4. Topics stay **out of `/readyz`**: readiness is unchanged. The wait lives in the consumer startup path only.
5. The probe never creates a topic. Each poll uses a FRESH `kafkago.Transport` (a shared transport serves metadata from
   its cached cluster layout and keeps answering "does not exist" after the topic appeared); the transport's cache is
   populated only by its own all-topics discovery request, so the probe observes the cluster without creating anything.
6. No new environment variable, no chart change, no contract change.

## Consequences

- A fresh cluster converges on its own: each producer's first event creates its topic, the wait ends, the group joins and
  the case load fills. No pod restart.
- A Kafka outage at boot no longer surfaces as the reader's join errors: the wait retries (logging at most every ~10 s)
  while `/readyz` reports the broker down. A broker going away AFTER a successful start is unchanged: the loop's own
  transient-fetch handling applies.
- The same gap exists on every other kafka-go group consumer in the fleet; each repository carries its own local copy of
  this wait (no shared module).

## Out of scope

- Any `/readyz` change.
- kafka-go's `WatchPartitionChanges` as the alternative: it triggers rebalances for every partition event, a broader
  behavioural change than waiting once at startup, and it was not verified against this defect.
- Topic creation by the service.
