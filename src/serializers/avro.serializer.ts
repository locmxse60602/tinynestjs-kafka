import { Injectable } from "@nestjs/common";
import { KafkaDeserializer, KafkaSerializer } from "../interfaces/serializer.interface";
import { SchemaRegistry } from '@kafkajs/confluent-schema-registry';

/**
 * Avro serializer for Kafka messages using Schema Registry
 */
@Injectable()
export class AvroKafkaSerializer implements KafkaSerializer {
  constructor(
    private readonly schemaRegistry: SchemaRegistry,
    private readonly schemaId: number
  ) {}

  /**
   * Serialize a value to a buffer using Avro schema from registry
   * @param value - The value to serialize
   * @returns The serialized value
   */
  async serialize(value: any): Promise<Buffer> {
    return await this.schemaRegistry.encode(this.schemaId, value);
  }
}

/**
 * Avro deserializer for Kafka messages using Schema Registry
 */
@Injectable()
export class AvroKafkaDeserializer implements KafkaDeserializer {
  constructor(
    private readonly schemaRegistry: SchemaRegistry
  ) {}

  /**
   * Deserialize a buffer to a value using Avro schema from registry
   * @param value - The buffer to deserialize
   * @returns The deserialized value
   */
  async deserialize(value: Buffer): Promise<any> {
    return await this.schemaRegistry.decode(value);
  }
}
