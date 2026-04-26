import { Producer, ProducerRecord, RecordMetadata } from "kafkajs";
import { Inject, Injectable, OnModuleDestroy } from "@nestjs/common";
import { KafkaService } from "./kafka.service";
import { KAFKA_MODULE_OPTIONS } from "./constants";
import { KafkaModuleOptions } from "./interfaces/kafka-options.interface";

/**
 * Kafka Transaction Service
 */
@Injectable()
export class KafkaTransactionService implements OnModuleDestroy {
  private transactionProducer: Producer;
  private isConnected = false;

  constructor(
    private readonly kafkaService: KafkaService,
    @Inject(KAFKA_MODULE_OPTIONS)
    private readonly options: KafkaModuleOptions
  ) {
    this.transactionProducer = this.kafkaService.createProducer({
      ...options.transaction,
      transactionalId:
        options.transaction?.transactionalId ||
        "tinynestjs-transactional-producer",
      maxInFlightRequests: 1,
      idempotent: true,
    });
  }

  async runInTransaction(
    callback: (transaction: {
      send: (record: ProducerRecord) => Promise<RecordMetadata[]>;
    }) => Promise<void>
  ) {
    await this.ensureConnected();
    const transaction = await this.transactionProducer.transaction();

    try {
      await callback({
        send: (record: ProducerRecord) => transaction.send(record),
      });
      await transaction.commit();
    } catch (error) {
      try {
        await transaction.abort();
      } catch {
        // Preserve the original transaction failure for callers.
      }
      throw error;
    }
  }

  async onModuleDestroy() {
    if (
      this.isConnected &&
      typeof this.transactionProducer.disconnect === "function"
    ) {
      await this.transactionProducer.disconnect();
      this.isConnected = false;
    }
  }

  private async ensureConnected() {
    if (
      this.isConnected ||
      typeof this.transactionProducer.connect !== "function"
    ) {
      return;
    }

    await this.transactionProducer.connect();
    this.isConnected = true;
  }
}
