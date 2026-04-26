# TinyNestJS Kafka Module Structure

```
tinynestjs-kafka/
├── src/
│   ├── constants.ts
│   ├── decorators/
│   │   ├── handle-kafka-error.decorator.ts
│   │   ├── index.ts
│   │   └── kafka.decorator.ts
│   ├── errors/
│   │   ├── index.ts
│   │   └── kafka.errors.ts
│   ├── interfaces/
│   │   ├── index.ts
│   │   ├── kafka-options.interface.ts
│   │   ├── metadata.ts
│   │   └── serializer.interface.ts
│   ├── serializers/
│   │   ├── avro.serializer.ts
│   │   ├── index.ts
│   │   └── json.serializer.ts
│   ├── index.ts
│   ├── kafka-consumer.service.ts
│   ├── kafka-reply.service.ts
│   ├── kafka-transaction.service.ts
│   ├── kafka.module.ts
│   └── kafka.service.ts
├── test/
│   ├── kafka-consumer.service.spec.ts
│   ├── kafka-reply.service.spec.ts
│   ├── kafka-transaction.service.spec.ts
│   ├── kafka.module.spec.ts
│   └── kafka.service.spec.ts
├── tsconfig.json
├── tsconfig.build.json
└── package.json
```

## Description

This is a lightweight Kafka module for NestJS applications. It provides
decorator-based consumers, producer access, request-reply helpers, transactional
publishing, JSON and Avro serializer utilities, and typed Kafka errors.

### Features

- NestJS dynamic module setup with sync and async configuration
- Provider-safe dependency injection through exported module tokens
- Decorator-based topic subscription with `SubscribeTo`
- Multiple consumer classes in one Nest app
- Shared KafkaJS consumers for compatible topic/group registrations
- Handler retry and DLQ publishing
- Producer lifecycle management and KafkaJS client option passthrough
- Request-reply correlation cleanup
- Transactional producer lifecycle support
- TypeScript public API exports
