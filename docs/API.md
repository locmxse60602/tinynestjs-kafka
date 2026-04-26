# Public API Reference

This reference is for developers consuming `@tinynestjs/kafka` in a NestJS
application. It maps the exported API to the source files that define the
runtime behavior.

## Public Exports

<!-- AUTO-GENERATED:PUBLIC_EXPORTS START -->
Generated from `src/index.ts`.

| Export Surface | Source | Purpose |
|---|---|---|
| `KafkaModule` | `src/kafka.module.ts` | Dynamic NestJS module for `forRoot` and `forRootAsync` setup. |
| `KafkaService` | `src/kafka.service.ts` | Producer lifecycle, sending messages, and low-level producer access. |
| `KafkaConsumerService` | `src/kafka-consumer.service.ts` | Decorator discovery, consumer registry, handler dispatch, retry, and DLQ behavior. |
| `KafkaReplyService` | `src/kafka-reply.service.ts` | Request-reply helper with correlation IDs and timeout cleanup. |
| `KafkaTransactionService` | `src/kafka-transaction.service.ts` | Transactional producer helper for atomic Kafka publishes. |
| `SubscribeTo` | `src/decorators/kafka.decorator.ts` | Decorates provider methods as Kafka topic handlers. |
| `SubcribeTo` | `src/decorators/kafka.decorator.ts` | Deprecated compatibility alias for `SubscribeTo`. |
| `HandleKafkaError` | `src/decorators/handle-kafka-error.decorator.ts` | Adds per-handler retry and DLQ metadata while wrapping handler errors. |
| `KafkaModuleOptions` | `src/interfaces/kafka-options.interface.ts` | Module configuration for KafkaJS client, producer, consumer, and transactions. |
| `SubscribeToMetadata` | `src/interfaces/metadata.ts` | Decorator metadata for topic, group, and handler options. |
| `KafkaConsumerHandlerOptions` | `src/interfaces/metadata.ts` | Per-handler consumer, subscribe, run, retry, and DLQ options. |
| `KafkaRetryOptions` | `src/interfaces/metadata.ts` | Retry count, delay, and backoff factor options. |
| `KafkaErrorHandlerOptions` | `src/interfaces/metadata.ts` | Retry and DLQ options for handler error handling. |
| `KafkaSerializer`, `KafkaDeserializer` | `src/interfaces/serializer.interface.ts` | Serializer contracts for message encoding and decoding utilities. |
| `JsonKafkaSerializer`, `JsonKafkaDeserializer` | `src/serializers/json.serializer.ts` | JSON serializer utilities. |
| `AvroKafkaSerializer`, `AvroKafkaDeserializer` | `src/serializers/avro.serializer.ts` | Confluent Schema Registry serializer utilities. |
| `KafkaConnectionError`, `KafkaMessageProcessingError` | `src/errors/kafka.errors.ts` | Typed errors for connection and handler processing failures. |
| `KAFKA_MODULE_OPTIONS`, `KAFKA_SUBSCRIBE_METADATA`, `LEGACY_KAFKA_SUBSCRIBE_METADATA`, `KAFKA_ERROR_HANDLER_METADATA` | `src/constants.ts` | Injection and metadata tokens used by the module internals. |
<!-- AUTO-GENERATED:PUBLIC_EXPORTS END -->

## Which Service Should I Inject?

<!-- AUTO-GENERATED:SERVICE_GUIDE START -->
Generated from exported services and current service responsibilities.

| Need | Inject / Use | Notes |
|---|---|---|
| Configure the library once per app/module | `KafkaModule.forRoot(...)` or `KafkaModule.forRootAsync(...)` | Registers all public services and imports Nest `DiscoveryModule` for decorator scanning. |
| Publish normal Kafka messages | `KafkaService` | Use `send(topic, messages)`. The service connects during module init and reconnects before send if needed. |
| Consume messages with decorators | `@SubscribeTo(...)` on an injectable provider method | Register the provider in your Nest module. `SubcribeTo` still works but is deprecated. |
| Host multiple consumers in one app | Multiple providers with `@SubscribeTo(...)` | Compatible topic/group registrations share a KafkaJS consumer; different groups/options get separate consumers. |
| Tune high-throughput consumers | `@SubscribeTo({ options: { run: { partitionsConsumedConcurrently }}})` | `options.run` maps to KafkaJS consumer run options except `eachMessage` and `eachBatch`, which are managed by the library. |
| Retry failed handlers | `@HandleKafkaError({ retry: true, retryCount, retryDelay })` or global `consumer` options | Per-handler settings override global consumer retry settings. |
| Send exhausted failures to a dead-letter topic | `@HandleKafkaError({ dlqTopic })` or global `consumer.dlqTopic` | DLQ payload includes original topic, partition, offset, handler, error, and serialized value. |
| Implement request-reply | `KafkaReplyService` | Sends request messages with correlation headers and exposes `handleReply` / `handleReplyPayload` for resolving replies. |
| Publish inside Kafka transactions | `KafkaTransactionService` | Use `runInTransaction`; the service connects and disconnects its transactional producer with Nest lifecycle hooks. |
| Use custom serialization | Serializer utilities or your own `KafkaSerializer` / `KafkaDeserializer` | Serializers are utility exports; message flow currently accepts KafkaJS `Message[]` values. |
<!-- AUTO-GENERATED:SERVICE_GUIDE END -->

## Configuration Shape

<!-- AUTO-GENERATED:CONFIG_REFERENCE START -->
Generated from `src/interfaces/kafka-options.interface.ts` and `src/interfaces/metadata.ts`.

| Option | Required | Description |
|---|---:|---|
| `brokers` | Yes | Kafka broker addresses passed to KafkaJS. |
| `clientId` | No | KafkaJS client id. Defaults differ for producer and consumer internals. |
| `ssl` | No | KafkaJS SSL configuration. |
| `sasl` | No | KafkaJS SASL configuration. |
| `connectionTimeout` | No | KafkaJS connection timeout. |
| `requestTimeout` | No | KafkaJS request timeout. |
| `retry` | No | KafkaJS client retry configuration. |
| `consumer.groupId` | Usually | Default group id for handlers that do not set one in `@SubscribeTo`. |
| `consumer.run` | No | KafkaJS consumer run options managed globally, except handler callbacks. |
| `consumer.retry`, `consumer.retryCount`, `consumer.retryDelay` | No | Global handler retry settings. |
| `consumer.dlqTopic` | No | Global dead-letter topic for exhausted handler failures. |
| `producer.allowAutoTopicCreation` | No | Producer topic creation behavior. Defaults to `true`. |
| `producer.idempotent` | No | KafkaJS idempotent producer setting. |
| `producer.maxInFlightRequests` | No | KafkaJS producer in-flight request limit. |
| `producer.transactionTimeout` | No | KafkaJS producer transaction timeout. |
| `producer.connectRetry` | No | Producer connection retry attempts, delay, and factor. |
| `transaction.transactionalId` | No | Transactional producer id. Defaults to `tinynestjs-transactional-producer`. |
<!-- AUTO-GENERATED:CONFIG_REFERENCE END -->

## Multiple Consumers In One App

Use separate injectable classes for separate business domains. The library scans
providers at module init and registers decorated handlers.

```typescript
@Injectable()
export class UserEventsConsumer {
  @SubscribeTo({ topic: 'user-events', groupId: 'app-events' })
  async handleUserEvent(payload: EachMessagePayload) {
    // process user event
  }
}

@Injectable()
export class OrderEventsConsumer {
  @SubscribeTo({ topic: 'order-events', groupId: 'app-events' })
  async handleOrderEvent(payload: EachMessagePayload) {
    // process order event
  }
}
```

Both handlers above can share a KafkaJS consumer because their group and consumer
options are compatible. Use a different `groupId` when a handler should receive
its own copy of messages.
