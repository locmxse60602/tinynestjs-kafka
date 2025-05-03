import { KafkaMessageProcessingError } from "../errors/kafka.errors";

export const HandleKafkaError = (options?: {
  retry?: boolean;
  retryCount?: number;
  dlqTopic?: string;
}) => {
  return (target: any, propertyKey: string, descriptor: PropertyDescriptor) => {
    const originalMethod = descriptor.value;

    descriptor.value = async function (...args: any[]) {
      try {
        return await originalMethod.apply(this, args);
      } catch (error) {
        const kafkaError = new KafkaMessageProcessingError(
          `Failed to process Kafka message: ${error.message}`,
          error
        );

        // Implement retry or DLQ logic here
        if (options?.retry) {
          // Retry logic
        }

        if (options?.dlqTopic) {
          // Send to DLQ
        }

        throw kafkaError;
      }
    };

    return descriptor;
  };
};
