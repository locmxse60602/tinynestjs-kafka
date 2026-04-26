import {
  ConsumerConfig,
  ConsumerRunConfig,
  KafkaConfig,
  ProducerConfig,
} from "kafkajs";
import { KafkaRetryOptions } from "./metadata";

/**
 * Options for the Kafka module
 * @param brokers - The brokers for the Kafka module
 * @param clientId - The client id for the Kafka module
 * @param ssl - Whether to use SSL for the Kafka module
 * @param sasl - The SASL options for the Kafka module
 * @param sasl.mechanism - The SASL mechanism for the Kafka module
 * @param sasl.username - The SASL username for the Kafka module
 * @param sasl.password - The SASL password for the Kafka module
 * @param connectionTimeout - The connection timeout for the Kafka module
 * @param requestTimeout - The request timeout for the Kafka module
 * @param retry - The retry options for the Kafka module
 * @param retry.initialRetryTime - The initial retry time for the Kafka module
 * @param retry.retries - The number of retries for the Kafka module
 * @param consumer - The consumer options for the Kafka module
 * @param consumer.groupId - The group id for the consumer
 * @param consumer.sessionTimeout - The session timeout for the consumer
 * @param consumer.heartbeatInterval - The heartbeat interval for the consumer
 * @param consumer.maxBytesPerPartition - The max bytes per partition for the consumer
 * @param producer - The producer options for the Kafka module
 * @param producer.idempotent - Whether to use idempotent producer for the Kafka module
 * @param producer.transactionTimeout - The transaction timeout for the producer
 * @param producer.maxInFlightRequests - The max in flight requests for the producer
 */
export interface KafkaModuleOptions {
  brokers: string[];
  clientId?: string;
  ssl?: KafkaConfig["ssl"];
  sasl?: KafkaConfig["sasl"];
  connectionTimeout?: number;
  requestTimeout?: number;
  retry?: KafkaConfig["retry"];
  consumer?: Partial<ConsumerConfig> & {
    groupId?: string;
    run?: Omit<ConsumerRunConfig, "eachMessage" | "eachBatch">;
    retry?: boolean | KafkaRetryOptions;
    retryCount?: number;
    retryDelay?: number;
    dlqTopic?: string;
  };
  producer?: Partial<ProducerConfig> & {
    allowAutoTopicCreation?: boolean;
    connectRetry?: KafkaRetryOptions;
  };
  transaction?: Partial<ProducerConfig> & {
    transactionalId?: string;
  };
}
