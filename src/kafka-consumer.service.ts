import { Injectable, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { Kafka, Consumer } from 'kafkajs';
import { KafkaModuleOptions } from './interfaces/kafka-options.interface';
import { DiscoveryService, MetadataScanner, Reflector } from '@nestjs/core';
import { SubscribeToMetadata } from './interfaces/metadata';

/**
 * Kafka consumer service
 * @param options - The options for the Kafka consumer
 * @param discoveryService - The discovery service for the Kafka consumer
 * @param metadataScanner - The metadata scanner for the Kafka consumer
 * @param reflector - The reflector for the Kafka consumer
 */
@Injectable()
export class KafkaConsumerService implements OnModuleInit, OnModuleDestroy {
  private kafka: Kafka;
  private consumers: Consumer[] = [];

  constructor(
    private readonly options: KafkaModuleOptions,
    private readonly discoveryService: DiscoveryService,
    private readonly metadataScanner: MetadataScanner,
    private readonly reflector: Reflector,
  ) {
    this.kafka = new Kafka({
      clientId: options.clientId || 'nestjs-kafka-consumer',
      brokers: options.brokers,
    });
  }

  /**
   * On module init
   */
  async onModuleInit() {
    await this.setupConsumers();
  }

  /**
   * Setup consumers
   */
  private async setupConsumers() {
    /**
     * Get all providers
     */
    const providers = this.discoveryService.getProviders();
    
    /**
     * Loop through all providers
     */
    for (const provider of providers) {
      const instance = provider.instance;
      if (!instance) continue;

      /**
       * Get the prototype of the instance
       */
      const prototype = Object.getPrototypeOf(instance);

      /**
       * Get all method names
       */
      const methodNames = this.metadataScanner.getAllMethodNames(prototype);
      for (const methodName of methodNames) {
        const callback = instance[methodName].bind(instance);
        const metadata: SubscribeToMetadata = this.reflector.get(
          'kafka:subscribe',
          callback,
        );

        /**
         * If metadata is found, subscribe to the topic
         */
        if (metadata) {
          await this.subscribeToTopic(
            metadata.topic,
            metadata.groupId || this.options.consumer?.groupId,
            callback,
            metadata.options,
          );
        }
      }
    }
  }

  /**
   * Subscribe to a topic
   * @param topic - The topic to subscribe to
   * @param groupId - The group id for the consumer
   * @param callback - The callback function for the consumer
   * @param options - The options for the consumer
   */
  private async subscribeToTopic(
    topic: string,
    groupId: string,
    callback: (payload: any) => Promise<void>,
    options?: Record<string, any>,
  ) {
    const consumer = this.kafka.consumer({
      groupId,
      ...options,
    });

    await consumer.connect();
    await consumer.subscribe({ topic });
    
    await consumer.run({
      eachMessage: async (payload) => {
        try {
          await callback(payload);
        } catch (err) {
          console.error(`Error processing message from topic ${topic}`, err);
        }
      },
    });

    this.consumers.push(consumer);
  }

  /**
   * On module destroy
   */
  async onModuleDestroy() {
    for (const consumer of this.consumers) {
      await consumer.disconnect();
    }
  }
}