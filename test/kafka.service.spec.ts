import { Test, TestingModule } from "@nestjs/testing";
import { Logger } from "@nestjs/common";
import { KafkaService } from "../src/kafka.service";
import { KafkaModuleOptions } from "../src/interfaces/kafka-options.interface";
import { KAFKA_MODULE_OPTIONS } from "../src/constants";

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

describe("KafkaService", () => {
  let service: KafkaService;
  let mockOptions: KafkaModuleOptions;
  let loggerWarnSpy: jest.SpyInstance;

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
        KafkaService,
        {
          provide: KAFKA_MODULE_OPTIONS,
          useValue: mockOptions,
        },
      ],
    }).compile();

    service = module.get<KafkaService>(KafkaService);
    loggerWarnSpy = jest
      .spyOn(Logger.prototype, "warn")
      .mockImplementation(() => {});

    // Force the isConnected property to be true for testing
    Object.defineProperty(service, "isConnected", {
      value: true,
      writable: true,
    });
  });

  afterEach(() => {
    jest.clearAllMocks();
    loggerWarnSpy.mockRestore();
    jest.useRealTimers();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  describe("lifecycle", () => {
    it("should connect on module init", async () => {
      const producer = service.getProducer();
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });

      await service.onModuleInit();

      expect(producer.connect).toHaveBeenCalled();
    });

    it("should not reconnect when already connected", async () => {
      const producer = service.getProducer();
      (producer.connect as jest.Mock).mockClear();

      await service.connect();

      expect(producer.connect).not.toHaveBeenCalled();
    });

    it("should throw a KafkaConnectionError when producer connection retries are exhausted", async () => {
      const producer = service.getProducer();
      const connectionError = new Error("connection failed");
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });
      (service as any).options = {
        ...mockOptions,
        producer: {
          ...mockOptions.producer,
          connectRetry: { retries: 0 },
        },
      };
      (producer.connect as jest.Mock).mockRejectedValueOnce(connectionError);

      await expect(service.connect()).rejects.toThrow(
        "Unable to connect Kafka producer after 1 attempts"
      );
    });

    it("should warn, wait, and retry when the first producer connection fails", async () => {
      jest.useFakeTimers();
      const producer = service.getProducer();
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });
      (service as any).options = {
        ...mockOptions,
        producer: {
          ...mockOptions.producer,
          connectRetry: { retries: 1, delay: 10, factor: 1 },
        },
      };
      (producer.connect as jest.Mock)
        .mockRejectedValueOnce(new Error("temporary connection failure"))
        .mockResolvedValueOnce(undefined);

      const connectPromise = service.connect();
      await Promise.resolve();
      jest.advanceTimersByTime(10);
      await connectPromise;

      expect(producer.connect).toHaveBeenCalledTimes(2);
      expect(loggerWarnSpy).toHaveBeenCalledWith(
        "Kafka producer connection failed. Retrying in 10ms (1/2)"
      );
    });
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

    it("should connect before sending if producer is not connected", async () => {
      // Set isConnected to false
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });

      const topic = "test-topic";
      const messages = [{ value: "test-message" }];
      const producer = service.getProducer();

      await service.send(topic, messages);

      expect(producer.connect).toHaveBeenCalled();
      expect(producer.send).toHaveBeenCalledWith({ topic, messages });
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

  describe("getKafka", () => {
    it("should return the Kafka client instance", () => {
      expect(service.getKafka()).toBeDefined();
    });
  });

  describe("onModuleDestroy", () => {
    it("should disconnect the producer when module is destroyed", async () => {
      const producer = service.getProducer();

      await service.onModuleDestroy();

      expect(producer.disconnect).toHaveBeenCalled();
    });

    it("should skip disconnect when producer is not connected", async () => {
      const producer = service.getProducer();
      Object.defineProperty(service, "isConnected", {
        value: false,
        writable: true,
      });

      await service.onModuleDestroy();

      expect(producer.disconnect).not.toHaveBeenCalled();
    });
  });
});
