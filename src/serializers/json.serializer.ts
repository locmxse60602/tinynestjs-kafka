import { Injectable } from "@nestjs/common";
import {
  KafkaDeserializer,
  KafkaSerializer,
} from "../interfaces/serializer.interface";

/**
 * Json serializer for Kafka messages
 */
@Injectable()
export class JsonKafkaSerializer implements KafkaSerializer {
  /**
   * Serialize a value to a buffer
   * @param value - The value to serialize
   * @returns The serialized value
   */
  serialize(value: any): Promise<Buffer> {
    return Promise.resolve(Buffer.from(JSON.stringify(value)));
  }
}

/**
 * Json deserializer for Kafka messages
 */
@Injectable()
export class JsonKafkaDeserializer implements KafkaDeserializer {
  /**
   * Deserialize a buffer to a value
   * @param value - The buffer to deserialize
   * @returns The deserialized value
   */
  deserialize(value: Buffer): Promise<any> {
    return Promise.resolve(JSON.parse(value.toString()));
  }
}
