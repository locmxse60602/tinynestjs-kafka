import { Test } from "@nestjs/testing";
import { KafkaModule } from "../src/kafka.module";
import { KafkaService } from "../src/kafka.service";
import { KafkaConsumerService } from "../src/kafka-consumer.service";
import { KafkaReplyService } from "../src/kafka-reply.service";
import { KafkaTransactionService } from "../src/kafka-transaction.service";

jest.mock("kafkajs", () => {
  const mockProducer = {
    connect: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
    send: jest.fn().mockResolvedValue({}),
  };

  const mockKafka = {
    producer: jest.fn().mockReturnValue(mockProducer),
    consumer: jest.fn(),
  };

  return {
    Kafka: jest.fn(() => mockKafka),
  };
});

describe("KafkaModule", () => {
  it("should compile forRoot with all public providers", async () => {
    const module = await Test.createTestingModule({
      imports: [
        KafkaModule.forRoot({
          brokers: ["localhost:9092"],
          consumer: { groupId: "test-group" },
        }),
      ],
    }).compile();

    expect(module.get(KafkaService)).toBeDefined();
    expect(module.get(KafkaConsumerService)).toBeDefined();
    expect(module.get(KafkaReplyService)).toBeDefined();
    expect(module.get(KafkaTransactionService)).toBeDefined();
  });

  it("should compile forRootAsync with all public providers", async () => {
    const module = await Test.createTestingModule({
      imports: [
        KafkaModule.forRootAsync({
          useFactory: () => ({
            brokers: ["localhost:9092"],
            consumer: { groupId: "test-group" },
          }),
        }),
      ],
    }).compile();

    expect(module.get(KafkaService)).toBeDefined();
    expect(module.get(KafkaConsumerService)).toBeDefined();
    expect(module.get(KafkaReplyService)).toBeDefined();
    expect(module.get(KafkaTransactionService)).toBeDefined();
  });
});
