# TinyNestJS Kafka Module Structure

```
tinynestjs-kafka/
├── src/
│   ├── decorators/
│   │   └── kafka.decorator.ts
│   ├── interfaces/
│   │   └── kafka-options.interface.ts
│   ├── kafka.module.ts
│   ├── kafka.service.ts
│   ├── kafka-consumer.service.ts
│   └── index.ts
├── test/
│   └── kafka.service.spec.ts
├── tsconfig.json
├── tsconfig.build.json
└── package.json
```

## Description

This is a lightweight Kafka module for NestJS applications. It provides a simple way to implement Kafka messaging in your NestJS application.

### Features

- Easy integration with NestJS applications
- Supports both producing and consuming Kafka messages
- Provides decorators for easy topic subscription
- Fully compatible with NestJS dependency injection
- TypeScript support 