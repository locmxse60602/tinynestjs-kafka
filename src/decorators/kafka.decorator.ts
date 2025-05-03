import { SetMetadata } from "@nestjs/common";
import { SubscribeToMetadata } from "../interfaces/metadata";

/**
 * Decorator to subscribe to a Kafka topic
 * @param metadata - The metadata for the subscriber
 * @param metadata.topic - The topic to subscribe to
 * @param metadata.groupId - The group id for the subscriber
 * @param metadata.options - The options for the subscriber
 * @returns The metadata for the subscriber
 */
export const SubcribeTo = (metadata: SubscribeToMetadata) =>
  SetMetadata("kafka:subscriber", {
    topic: metadata.topic,
    groupId: metadata.groupId,
    options: metadata.options,
  });
