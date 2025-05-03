import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { Kafka, Producer, ProducerConfig } from 'kafkajs';
import { KafkaModuleOptions } from './interfaces/kafka-options.interface';

/**
 * Kafka service
 * @param options - The options for the Kafka service
 */
@Injectable()
export class KafkaService implements OnModuleDestroy {
  private kafka: Kafka;
  private producer: Producer;
  private isConnected = false;

  constructor(private readonly options: KafkaModuleOptions) {
    this.kafka = new Kafka({
      clientId: options.clientId || 'tinynestjs-kafka-client',
      brokers: options.brokers,
    });
    this.producer = this.kafka.producer({
      allowAutoTopicCreation: options.producer?.allowAutoTopicCreation ?? true,
    });
    this.connect();
  }

  /**
   * Connect to Kafka
   */
  private async connect() {
    try {
      await this.producer.connect();
      this.isConnected = true;
    } catch (err) {
      setTimeout(() => this.connect(), 5000);
    }
  }

  /**
   * Send a message to Kafka
   * @param topic - The topic to send the message to
   * @param messages - The messages to send
   * @returns The result of the send
   */
  async send(topic: string, messages: Array<{ value: string; key?: string }>) {
    if (!this.isConnected) {
      throw new Error('Producer is not connected to Kafka');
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

  /**
   * On module destroy
   */
  async onModuleDestroy() {
    await this.producer.disconnect();
  }
}