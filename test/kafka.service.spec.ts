import { Test, TestingModule } from "@nestjs/testing";
import { KafkaService } from "../src/kafka.service";
import { KafkaModuleOptions } from "../src/interfaces/kafka-options.interface";
import { Inject } from "@nestjs/common";

// Mock kafkajs module
jest.mock("kafkajs", () => {
  const mockProducer = {
    connect: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
    send: jest.fn().mockResolvedValue({}),
  };

  const mockKafka = {
    producer: jest.fn().mockReturnValue(mockProducer),
  };

  return {
    Kafka: jest.fn(() => mockKafka),
  };
});

// Create a test version of KafkaService that explicitly injects the options using the token
class TestKafkaService extends KafkaService {
  constructor(@Inject('TINYNESTJS_KAFKA_MODULE_OPTIONS') options: KafkaModuleOptions) {
    super(options);
  }
}

describe("KafkaService", () => {
  let service: KafkaService;
  let mockOptions: KafkaModuleOptions;

  beforeEach(async () => {
    mockOptions = {
      brokers: ["localhost:9092"],
      clientId: "test-client",
      producer: {
        allowAutoTopicCreation: true,
      },
    };

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        // Use the test version of KafkaService that explicitly uses the token
        {
          provide: KafkaService,
          useClass: TestKafkaService,
        },
        {
          provide: "TINYNESTJS_KAFKA_MODULE_OPTIONS",
          useValue: mockOptions,
        },
      ],
    }).compile();

    service = module.get<KafkaService>(KafkaService);

    // Force the isConnected property to be true for testing
    Object.defineProperty(service, "isConnected", {
      value: true,
      writable: true,
    });
  });

  afterEach(() => {
    jest.clearAllMocks();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  describe("send", () => {
    it("should send messages to a topic", async () => {
      const topic = "test-topic";
      const messages = [{ value: "test-message", key: "test-key" }];

      const producer = service.getProducer();

      await service.send(topic, messages);

      expect(producer.send).toHaveBeenCalledWith({
        topic,
        messages,
      });
    });

    it("should throw an error if producer is not connected", async () => {
      // Set isConnected to false
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });

      const topic = "test-topic";
      const messages = [{ value: "test-message" }];

      await expect(service.send(topic, messages)).rejects.toThrow(
        "Producer is not connected to Kafka"
      );
    });
  });

  describe("createProducer", () => {
    it("should create a new producer with custom config", () => {
      const customConfig = { allowAutoTopicCreation: false };
      const kafka = require("kafkajs").Kafka();

      service.createProducer(customConfig);

      expect(kafka.producer).toHaveBeenCalledWith(customConfig);
    });
  });

  describe("getProducer", () => {
    it("should return the producer instance", () => {
      const producer = service.getProducer();

      expect(producer).toBeDefined();
      expect(producer.connect).toBeDefined();
      expect(producer.send).toBeDefined();
    });
  });

  describe("onModuleDestroy", () => {
    it("should disconnect the producer when module is destroyed", async () => {
      const producer = service.getProducer();

      await service.onModuleDestroy();

      expect(producer.disconnect).toHaveBeenCalled();
    });
  });
});
