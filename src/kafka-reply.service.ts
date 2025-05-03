import { Injectable } from "@nestjs/common";
import { v4 as uuidv4 } from "uuid";
import { KafkaService } from "./kafka.service";
import { KafkaConsumerService } from "./kafka-consumer.service";

/**
 * Kafka reply service
 * @param kafkaService - The Kafka service
 */
@Injectable()
export class KafkaReplyService {
  private correlationMap = new Map<
    string,
    { resolve: Function; timeout: NodeJS.Timeout }
  >();

  constructor(
    private readonly kafkaService: KafkaService,
    private readonly kafkaConsumerService: KafkaConsumerService
  ) {}

  /**
   * Request a reply from a Kafka topic
   * @param topic - The topic to send the request to
   * @param message - The message to send
   * @param replyTopic - The topic to reply to
   * @param timeout - The timeout for the request
   * @returns The reply from the Kafka topic
   */
  async request(
    topic: string,
    message: any,
    replyTopic: string,
    timeout = 30000
  ): Promise<any> {
    const correlationId = uuidv4();
    return new Promise((resolve, reject) => {
      const timeoutId = setTimeout(() => {
        this.correlationMap.delete(correlationId);
        reject(new Error("Request timed out"));
      }, timeout);

      this.correlationMap.set(correlationId, { resolve, timeout: timeoutId });

      // Convert the message to include the header information in the value
      const messageWithHeaders = {
        ...message,
        _headers: { correlationId, replyTo: replyTopic },
      };

      this.kafkaService.send(topic, [
        {
          value: JSON.stringify(messageWithHeaders),
        },
      ]);
    });
  }
}
