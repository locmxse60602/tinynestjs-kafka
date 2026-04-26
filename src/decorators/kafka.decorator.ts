import { SetMetadata } from "@nestjs/common";
import { KAFKA_SUBSCRIBE_METADATA } from "../constants";
import { SubscribeToMetadata } from "../interfaces/metadata";

/**
 * Decorator to subscribe to a Kafka topic
 * @param metadata - The metadata for the subscriber
 * @param metadata.topic - The topic to subscribe to
 * @param metadata.groupId - The group id for the subscriber
 * @param metadata.options - The options for the subscriber
 * @returns The metadata for the subscriber
 */
export const SubscribeTo = (metadata: SubscribeToMetadata) =>
  SetMetadata(KAFKA_SUBSCRIBE_METADATA, {
    topic: metadata.topic,
    groupId: metadata.groupId,
    options: metadata.options,
  });

/**
 * @deprecated Use SubscribeTo instead.
 */
export const SubcribeTo = SubscribeTo;
