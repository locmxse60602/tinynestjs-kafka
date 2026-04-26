import { SetMetadata } from "@nestjs/common";
import { KAFKA_ERROR_HANDLER_METADATA } from "../constants";
import { KafkaErrorHandlerOptions } from "../interfaces/metadata";
import { KafkaMessageProcessingError } from "../errors/kafka.errors";

export const HandleKafkaError = (options: KafkaErrorHandlerOptions = {}) => {
  return (target: any, propertyKey: string, descriptor: PropertyDescriptor) => {
    const originalMethod = descriptor.value;

    descriptor.value = async function (...args: any[]) {
      try {
        return await originalMethod.apply(this, args);
      } catch (error: any) {
        const kafkaError = new KafkaMessageProcessingError(
          `Failed to process Kafka message: ${error.message}`,
          error
        );

        throw kafkaError;
      }
    };

    SetMetadata(KAFKA_ERROR_HANDLER_METADATA, options)(
      target,
      propertyKey,
      descriptor
    );

    return descriptor;
  };
};
