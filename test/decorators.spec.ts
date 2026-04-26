import "reflect-metadata";
import {
  KAFKA_ERROR_HANDLER_METADATA,
  KAFKA_SUBSCRIBE_METADATA,
} from "../src/constants";
import { KafkaMessageProcessingError } from "../src/errors";
import { HandleKafkaError, SubcribeTo, SubscribeTo } from "../src/decorators";

describe("Kafka decorators", () => {
  it("should attach subscription metadata with SubscribeTo", () => {
    class TestConsumer {
      @SubscribeTo({ topic: "events", groupId: "events-group" })
      handle() {}
    }

    const metadata = Reflect.getMetadata(
      KAFKA_SUBSCRIBE_METADATA,
      TestConsumer.prototype.handle
    );

    expect(metadata).toEqual({
      topic: "events",
      groupId: "events-group",
      options: undefined,
    });
  });

  it("should keep the misspelled SubcribeTo alias for compatibility", () => {
    class TestConsumer {
      @SubcribeTo({ topic: "legacy-events" })
      handle() {}
    }

    expect(
      Reflect.getMetadata(
        KAFKA_SUBSCRIBE_METADATA,
        TestConsumer.prototype.handle
      )
    ).toEqual({
      topic: "legacy-events",
      groupId: undefined,
      options: undefined,
    });
  });

  it("should attach error handler metadata and wrap thrown errors", async () => {
    class TestConsumer {
      @HandleKafkaError({ retry: true, retryCount: 2, dlqTopic: "events.dlq" })
      async handle() {
        throw new Error("boom");
      }
    }

    const consumer = new TestConsumer();

    expect(
      Reflect.getMetadata(
        KAFKA_ERROR_HANDLER_METADATA,
        TestConsumer.prototype.handle
      )
    ).toEqual({ retry: true, retryCount: 2, dlqTopic: "events.dlq" });
    await expect(consumer.handle()).rejects.toThrow(
      KafkaMessageProcessingError
    );
  });
});
