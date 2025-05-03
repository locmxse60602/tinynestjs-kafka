
/**
 * Serializer for Kafka messages
 * @param T - The type of the message
 */
export interface KafkaSerializer<T = any> {
  serialize(value: T): Promise<Buffer>;
}

/**
 * Deserializer for Kafka messages
 * @param T - The type of the message
 */
export interface KafkaDeserializer<T = any> {
  deserialize(value: Buffer): Promise<T>;
}
