import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { Kafka, Message, Producer, ProducerConfig } from "kafkajs";
import { KAFKA_MODULE_OPTIONS } from "./constants";
import { KafkaConnectionError } from "./errors";
import { KafkaModuleOptions } from "./interfaces/kafka-options.interface";

/**
 * Kafka service
 * @param options - The options for the Kafka service
 */
@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private kafka: Kafka;
  private producer: Producer;
  private isConnected = false;
  private connectPromise?: Promise<void>;

  constructor(
    @Inject(KAFKA_MODULE_OPTIONS)
    private readonly options: KafkaModuleOptions
  ) {
    this.kafka = new Kafka({
      clientId: options.clientId || "tinynestjs-kafka-client",
      brokers: options.brokers,
      ssl: options.ssl,
      sasl: options.sasl,
      connectionTimeout: options.connectionTimeout,
      requestTimeout: options.requestTimeout,
      retry: options.retry,
    });
    this.producer = this.kafka.producer({
      allowAutoTopicCreation: options.producer?.allowAutoTopicCreation ?? true,
      idempotent: options.producer?.idempotent,
      maxInFlightRequests: options.producer?.maxInFlightRequests,
      transactionTimeout: options.producer?.transactionTimeout,
    });
  }

  async onModuleInit() {
    await this.connect();
  }

  /**
   * Connect to Kafka
   */
  async connect() {
    if (this.isConnected) {
      return;
    }

    if (!this.connectPromise) {
      this.connectPromise = this.connectWithRetry().finally(() => {
        this.connectPromise = undefined;
      });
    }

    await this.connectPromise;
  }

  private async connectWithRetry() {
    const retryOptions = this.options.producer?.connectRetry;
    const maxAttempts =
      (retryOptions?.retries ?? this.options.retry?.retries ?? 5) + 1;
    const initialDelay =
      retryOptions?.delay ?? this.options.retry?.initialRetryTime ?? 300;
    const factor = retryOptions?.factor ?? 2;

    let lastError: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      try {
        await this.producer.connect();
        this.isConnected = true;
        return;
      } catch (error) {
        lastError = error;
        if (attempt >= maxAttempts) {
          break;
        }

        const delay = initialDelay * Math.pow(factor, attempt - 1);
        this.logger.warn(
          `Kafka producer connection failed. Retrying in ${delay}ms (${attempt}/${maxAttempts})`
        );
        await this.delay(delay);
      }
    }

    throw new KafkaConnectionError(
      `Unable to connect Kafka producer after ${maxAttempts} attempts`,
      lastError
    );
  }

  /**
   * Send a message to Kafka
   * @param topic - The topic to send the message to
   * @param messages - The messages to send
   * @returns The result of the send
   */
  async send(topic: string, messages: Message[]) {
    if (!this.isConnected) {
      await this.connect();
    }
    return this.producer.send({ topic, messages });
  }

  /**
   * Create a new producer with custom configuration
   * @param config - The configuration for the producer
   * @returns A new producer instance
   */
  createProducer(config: ProducerConfig): Producer {
    return this.kafka.producer(config);
  }

  /**
   * Get the producer
   * @returns The producer
   */
  getProducer(): Producer {
    return this.producer;
  }

  getKafka(): Kafka {
    return this.kafka;
  }

  /**
   * On module destroy
   */
  async onModuleDestroy() {
    if (!this.isConnected) {
      return;
    }

    await this.producer.disconnect();
    this.isConnected = false;
  }

  private delay(milliseconds: number) {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
  }
}
