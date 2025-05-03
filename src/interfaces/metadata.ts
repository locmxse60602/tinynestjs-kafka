
/**
 * Metadata for a Kafka subscriber
 * @param topic - The topic to subscribe to
 * @param groupId - The group id for the subscriber
 * @param options - The options for the subscriber
 */
export interface SubscribeToMetadata {
  topic: string;
  groupId: string;
  options: Record<string, any>;
}

