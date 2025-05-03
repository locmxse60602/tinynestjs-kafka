import { Transaction, Producer, ProducerRecord, RecordMetadata } from "kafkajs";
import { KafkaService } from "./kafka.service";
import { Injectable } from "@nestjs/common";

/**
 * Kafka Transaction Service
 */
@Injectable()
export class KafkaTransactionService {
  private transactionProducer: Producer;

  constructor(private readonly kafkaService: KafkaService) {
    this.transactionProducer = this.kafkaService.createProducer({
      transactionalId: 'tinynestjs-transactional-producer',
      maxInFlightRequests: 1,
      idempotent: true,
    });
  }

  async runInTransaction(
    callback: (transaction: { send: (record: ProducerRecord) => Promise<RecordMetadata[]> }) => Promise<void>
  ) {
    const transaction = await this.transactionProducer.transaction();
    
    try {
      await callback({
        send: (record: ProducerRecord) => transaction.send(record),
      });
      await transaction.commit();
    } catch (error) {
      await transaction.abort();
      throw error;
    }
  }
}