import {
  ConsumerRunConfig,
  ConsumerSubscribeTopic,
  ConsumerConfig,
} from "kafkajs";

export interface KafkaRetryOptions {
  retries?: number;
  delay?: number;
  factor?: number;
}

export interface KafkaDlqOptions {
  topic: string;
}

export interface KafkaErrorHandlerOptions {
  retry?: boolean | KafkaRetryOptions;
  retryCount?: number;
  retryDelay?: number;
  dlqTopic?: string;
}

export interface KafkaConsumerHandlerOptions
  extends Omit<Partial<ConsumerConfig>, "retry"> {
  subscribe?: Omit<ConsumerSubscribeTopic, "topic">;
  run?: Omit<ConsumerRunConfig, "eachMessage" | "eachBatch">;
  retry?: boolean | KafkaRetryOptions;
  retryCount?: number;
  retryDelay?: number;
  dlqTopic?: string;
}

export interface SubscribeToMetadata {
  topic: string;
  groupId?: string;
  options?: KafkaConsumerHandlerOptions;
}
