/**
 * Error class for Kafka connection errors
 */
export class KafkaConnectionError extends Error {
  constructor(message: string, public readonly originalError?: unknown) {
    super(message);
    this.name = "KafkaConnectionError";
  }
}

/**
 * Error class for Kafka message processing errors
 */
export class KafkaMessageProcessingError extends Error {
  constructor(message: string, public readonly originalError?: Error) {
    super(message);
    this.name = "KafkaMessageProcessingError";
  }
}
