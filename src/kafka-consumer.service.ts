import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { DiscoveryService, MetadataScanner, Reflector } from "@nestjs/core";
import {
  Consumer,
  EachMessagePayload,
  Kafka,
  KafkaMessage,
  Message,
} from "kafkajs";
import {
  KAFKA_ERROR_HANDLER_METADATA,
  KAFKA_MODULE_OPTIONS,
  KAFKA_SUBSCRIBE_METADATA,
  LEGACY_KAFKA_SUBSCRIBE_METADATA,
} from "./constants";
import { KafkaMessageProcessingError } from "./errors";
import { KafkaModuleOptions } from "./interfaces/kafka-options.interface";
import {
  KafkaConsumerHandlerOptions,
  KafkaErrorHandlerOptions,
  KafkaRetryOptions,
  SubscribeToMetadata,
} from "./interfaces/metadata";
import { KafkaService } from "./kafka.service";

interface KafkaHandlerRegistration {
  topic: string;
  groupId: string;
  callback: (payload: EachMessagePayload) => Promise<void>;
  handlerName: string;
  options?: KafkaConsumerHandlerOptions;
  errorOptions?: KafkaErrorHandlerOptions;
}

interface ConsumerRegistryEntry {
  consumer: Consumer;
  topics: Set<string>;
  handlersByTopic: Map<string, KafkaHandlerRegistration[]>;
  runOptions?: KafkaConsumerHandlerOptions["run"];
}

@Injectable()
export class KafkaConsumerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaConsumerService.name);
  private readonly kafka: Kafka;
  private readonly consumers: Consumer[] = [];
  private readonly registry = new Map<string, ConsumerRegistryEntry>();

  constructor(
    @Inject(KAFKA_MODULE_OPTIONS)
    private readonly options: KafkaModuleOptions,
    private readonly discoveryService: DiscoveryService,
    private readonly metadataScanner: MetadataScanner,
    private readonly reflector: Reflector,
    private readonly kafkaService: KafkaService
  ) {
    this.kafka = new Kafka({
      clientId: options.clientId || "nestjs-kafka-consumer",
      brokers: options.brokers,
      ssl: options.ssl,
      sasl: options.sasl,
      connectionTimeout: options.connectionTimeout,
      requestTimeout: options.requestTimeout,
      retry: options.retry,
    });
  }

  async onModuleInit() {
    await this.setupConsumers();
  }

  private async setupConsumers() {
    const registrations = this.discoverHandlers();

    for (const registration of registrations) {
      await this.registerHandler(registration);
    }

    await Promise.all(
      Array.from(this.registry.values()).map((entry) =>
        this.startConsumer(entry)
      )
    );
  }

  private discoverHandlers(): KafkaHandlerRegistration[] {
    const providers = this.discoveryService.getProviders();
    const registrations: KafkaHandlerRegistration[] = [];

    for (const provider of providers) {
      const instance = provider.instance;
      if (!instance) {
        continue;
      }

      const prototype = Object.getPrototypeOf(instance);
      const methodNames = this.metadataScanner.getAllMethodNames(prototype);

      for (const methodName of methodNames) {
        const methodRef = prototype[methodName];
        const metadata = this.getSubscribeMetadata(methodRef);

        if (!metadata) {
          continue;
        }

        const groupId = metadata.groupId || this.options.consumer?.groupId;
        if (!groupId) {
          throw new KafkaMessageProcessingError(
            `Kafka handler ${instance.constructor.name}.${methodName} requires a groupId`
          );
        }

        registrations.push({
          topic: metadata.topic,
          groupId,
          callback: instance[methodName].bind(instance),
          handlerName: `${instance.constructor.name}.${methodName}`,
          options: metadata.options,
          errorOptions: this.getErrorHandlerMetadata(methodRef),
        });
      }
    }

    return registrations;
  }

  private getSubscribeMetadata(methodRef: (...args: any[]) => any) {
    return (
      this.reflector.get<SubscribeToMetadata>(
        KAFKA_SUBSCRIBE_METADATA,
        methodRef
      ) ||
      this.reflector.get<SubscribeToMetadata>(
        LEGACY_KAFKA_SUBSCRIBE_METADATA,
        methodRef
      ) ||
      this.reflector.get<SubscribeToMetadata>("kafka:subscribe", methodRef)
    );
  }

  private getErrorHandlerMetadata(methodRef: (...args: any[]) => any) {
    return this.reflector.get<KafkaErrorHandlerOptions>(
      KAFKA_ERROR_HANDLER_METADATA,
      methodRef
    );
  }

  private async registerHandler(registration: KafkaHandlerRegistration) {
    const key = this.getConsumerKey(registration);
    let entry = this.registry.get(key);

    if (!entry) {
      const consumer = this.kafka.consumer({
        ...this.getModuleConsumerConfig(),
        ...this.getConsumerConfig(registration.options),
        groupId: registration.groupId,
      });

      entry = {
        consumer,
        topics: new Set<string>(),
        handlersByTopic: new Map<string, KafkaHandlerRegistration[]>(),
        runOptions: {
          ...this.options.consumer?.run,
          ...registration.options?.run,
        },
      };
      this.registry.set(key, entry);
      this.consumers.push(consumer);
    }

    entry.topics.add(registration.topic);
    const topicHandlers = entry.handlersByTopic.get(registration.topic) || [];
    entry.handlersByTopic.set(registration.topic, [
      ...topicHandlers,
      registration,
    ]);
  }

  private async startConsumer(entry: ConsumerRegistryEntry) {
    await entry.consumer.connect();

    for (const topic of entry.topics) {
      const firstHandler = entry.handlersByTopic.get(topic)?.[0];
      await entry.consumer.subscribe({
        topic,
        ...(firstHandler?.options?.subscribe || {}),
      });
    }

    await entry.consumer.run({
      ...entry.runOptions,
      eachMessage: async (payload) => {
        await this.dispatchMessage(entry, payload);
      },
    });
  }

  private async dispatchMessage(
    entry: ConsumerRegistryEntry,
    payload: EachMessagePayload
  ) {
    const handlers = entry.handlersByTopic.get(payload.topic) || [];

    await Promise.all(
      handlers.map((handler) => this.executeHandler(handler, payload))
    );
  }

  private async executeHandler(
    handler: KafkaHandlerRegistration,
    payload: EachMessagePayload
  ) {
    const errorOptions = {
      ...this.getGlobalErrorOptions(),
      ...handler.options,
      ...handler.errorOptions,
    };
    const retryOptions = this.getRetryOptions(errorOptions);
    const attempts = retryOptions.retries + 1;
    let lastError: unknown;

    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        await handler.callback(payload);
        return;
      } catch (error) {
        lastError = error;

        if (attempt >= attempts) {
          break;
        }

        await this.delay(
          retryOptions.delay * Math.pow(retryOptions.factor, attempt - 1)
        );
      }
    }

    await this.handleExhaustedError(handler, payload, lastError);
  }

  private async handleExhaustedError(
    handler: KafkaHandlerRegistration,
    payload: EachMessagePayload,
    error: unknown
  ) {
    const message = `Error processing Kafka message in ${handler.handlerName} from topic ${payload.topic}`;
    this.logger.error(
      message,
      error instanceof Error ? error.stack : String(error)
    );

    const errorOptions = {
      ...this.getGlobalErrorOptions(),
      ...handler.options,
      ...handler.errorOptions,
    };

    if (errorOptions.dlqTopic) {
      await this.publishToDlq(errorOptions.dlqTopic, payload, handler, error);
      return;
    }

    throw new KafkaMessageProcessingError(
      message,
      error instanceof Error ? error : new Error(String(error))
    );
  }

  private async publishToDlq(
    topic: string,
    payload: EachMessagePayload,
    handler: KafkaHandlerRegistration,
    error: unknown
  ) {
    const dlqMessage: Message = {
      key: payload.message.key || undefined,
      value: JSON.stringify({
        topic: payload.topic,
        partition: payload.partition,
        offset: payload.message.offset,
        handler: handler.handlerName,
        error: error instanceof Error ? error.message : String(error),
        value: this.serializeMessageValue(payload.message),
      }),
      headers: {
        "x-original-topic": payload.topic,
        "x-original-partition": String(payload.partition),
        "x-original-offset": payload.message.offset,
        "x-error-handler": handler.handlerName,
      },
    };

    await this.kafkaService.send(topic, [dlqMessage]);
  }

  private serializeMessageValue(message: KafkaMessage) {
    if (!message.value) {
      return null;
    }

    return message.value.toString();
  }

  /**
   * Subscribe to a single topic. Kept for low-level tests and advanced callers.
   */
  private async subscribeToTopic(
    topic: string,
    groupId: string,
    callback: (payload: EachMessagePayload) => Promise<void>,
    options?: KafkaConsumerHandlerOptions
  ) {
    const registration: KafkaHandlerRegistration = {
      topic,
      groupId,
      callback,
      handlerName: callback.name || "anonymous",
      options,
    };

    await this.registerHandler(registration);
    const entry = this.registry.get(this.getConsumerKey(registration));
    if (entry) {
      await this.startConsumer(entry);
    }
  }

  async onModuleDestroy() {
    await Promise.all(
      this.consumers.map(async (consumer) => {
        try {
          await consumer.disconnect();
        } catch (error) {
          this.logger.warn(
            `Failed to disconnect Kafka consumer: ${
              error instanceof Error ? error.message : String(error)
            }`
          );
        }
      })
    );
  }

  private getConsumerKey(registration: KafkaHandlerRegistration) {
    return JSON.stringify({
      groupId: registration.groupId,
      options: this.getConsumerConfig(registration.options),
      run: {
        ...this.options.consumer?.run,
        ...registration.options?.run,
      },
    });
  }

  private getConsumerConfig(options?: KafkaConsumerHandlerOptions) {
    const {
      subscribe,
      run,
      retry,
      retryCount,
      retryDelay,
      dlqTopic,
      ...consumerConfig
    } = options || {};

    return consumerConfig;
  }

  private getModuleConsumerConfig() {
    const { run, retry, retryCount, retryDelay, dlqTopic, ...consumerConfig } =
      this.options.consumer || {};

    return consumerConfig;
  }

  private getGlobalErrorOptions(): KafkaErrorHandlerOptions {
    return {
      retry: this.options.consumer?.retry,
      retryCount: this.options.consumer?.retryCount,
      retryDelay: this.options.consumer?.retryDelay,
      dlqTopic: this.options.consumer?.dlqTopic,
    };
  }

  private getRetryOptions(
    options: KafkaErrorHandlerOptions
  ): Required<KafkaRetryOptions> {
    if (typeof options.retry === "object") {
      return {
        retries: options.retry.retries ?? options.retryCount ?? 0,
        delay: options.retry.delay ?? options.retryDelay ?? 100,
        factor: options.retry.factor ?? 1,
      };
    }

    return {
      retries: options.retry ? options.retryCount ?? 1 : 0,
      delay: options.retryDelay ?? 100,
      factor: 1,
    };
  }

  private delay(milliseconds: number) {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
  }
}
