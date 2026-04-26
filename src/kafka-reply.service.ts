import { Injectable } from "@nestjs/common";
import { v4 as uuidv4 } from "uuid";
import { EachMessagePayload } from "kafkajs";
import { KafkaService } from "./kafka.service";

/**
 * Kafka reply service
 * @param kafkaService - The Kafka service
 */
@Injectable()
export class KafkaReplyService {
  private correlationMap = new Map<
    string,
    {
      resolve: (value: any) => void;
      reject: (error: Error) => void;
      timeout: NodeJS.Timeout;
    }
  >();

  constructor(private readonly kafkaService: KafkaService) {}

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
    const requestPromise = new Promise((resolve, reject) => {
      const timeoutId = setTimeout(() => {
        this.correlationMap.delete(correlationId);
        reject(new Error("Request timed out"));
      }, timeout);

      this.correlationMap.set(correlationId, {
        resolve: (value: any) => {
          clearTimeout(timeoutId);
          this.correlationMap.delete(correlationId);
          resolve(value);
        },
        reject: (error: Error) => {
          clearTimeout(timeoutId);
          this.correlationMap.delete(correlationId);
          reject(error);
        },
        timeout: timeoutId,
      });
    });

    const messageWithHeaders = {
      ...message,
      _headers: { correlationId, replyTo: replyTopic },
    };

    try {
      await this.kafkaService.send(topic, [
        {
          value: JSON.stringify(messageWithHeaders),
          headers: {
            correlationId,
            replyTo: replyTopic,
          },
        },
      ]);
    } catch (error) {
      const correlation = this.correlationMap.get(correlationId);
      correlation?.reject(
        error instanceof Error ? error : new Error(String(error))
      );
    }

    return requestPromise;
  }

  handleReply(correlationId: string, value: any) {
    const correlation = this.correlationMap.get(correlationId);
    if (!correlation) {
      return false;
    }

    correlation.resolve(value);
    return true;
  }

  handleReplyPayload(payload: EachMessagePayload) {
    const correlationId = this.getCorrelationId(payload);
    if (!correlationId) {
      return false;
    }

    return this.handleReply(correlationId, payload.message.value?.toString());
  }

  private getCorrelationId(payload: EachMessagePayload) {
    const headerValue = payload.message.headers?.correlationId;
    if (Buffer.isBuffer(headerValue)) {
      return headerValue.toString();
    }

    if (typeof headerValue === "string") {
      return headerValue;
    }

    return undefined;
  }
}
