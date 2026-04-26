import { Test, TestingModule } from "@nestjs/testing";
import { Logger } from "@nestjs/common";
import { KafkaConsumerService } from "../src/kafka-consumer.service";
import { KafkaModuleOptions } from "../src/interfaces/kafka-options.interface";
import { DiscoveryService, MetadataScanner, Reflector } from "@nestjs/core";
import { KAFKA_MODULE_OPTIONS } from "../src/constants";
import { KafkaService } from "../src/kafka.service";

// Mock kafkajs module
jest.mock("kafkajs", () => {
  const mockConsumer = {
    connect: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
    subscribe: jest.fn().mockResolvedValue(undefined),
    run: jest.fn().mockResolvedValue(undefined),
  };

  const mockKafka = {
    consumer: jest.fn().mockReturnValue(mockConsumer),
  };

  return {
    Kafka: jest.fn(() => mockKafka),
  };
});

describe("KafkaConsumerService", () => {
  let service: KafkaConsumerService;
  let mockOptions: KafkaModuleOptions;
  let mockDiscoveryService: Partial<DiscoveryService>;
  let mockMetadataScanner: Partial<MetadataScanner>;
  let mockReflector: Partial<Reflector>;
  let mockKafkaService: Partial<KafkaService>;
  let loggerErrorSpy: jest.SpyInstance;
  let loggerWarnSpy: jest.SpyInstance;

  beforeEach(async () => {
    mockOptions = {
      brokers: ["localhost:9092"],
      clientId: "test-client",
      consumer: {
        groupId: "test-group-id",
      },
    };

    // Mock discovery service
    mockDiscoveryService = {
      getProviders: jest.fn().mockReturnValue([]),
    };

    // Mock metadata scanner
    mockMetadataScanner = {
      getAllMethodNames: jest.fn().mockReturnValue([]),
    };

    // Mock reflector
    mockReflector = {
      get: jest.fn().mockReturnValue(null),
    };

    mockKafkaService = {
      send: jest.fn().mockResolvedValue(undefined),
    };
    loggerErrorSpy = jest
      .spyOn(Logger.prototype, "error")
      .mockImplementation(() => {});
    loggerWarnSpy = jest
      .spyOn(Logger.prototype, "warn")
      .mockImplementation(() => {});

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        KafkaConsumerService,
        {
          provide: KAFKA_MODULE_OPTIONS,
          useValue: mockOptions,
        },
        {
          provide: DiscoveryService,
          useValue: mockDiscoveryService,
        },
        {
          provide: MetadataScanner,
          useValue: mockMetadataScanner,
        },
        {
          provide: Reflector,
          useValue: mockReflector,
        },
        {
          provide: KafkaService,
          useValue: mockKafkaService,
        },
      ],
    }).compile();

    service = module.get<KafkaConsumerService>(KafkaConsumerService);
  });

  afterEach(() => {
    jest.clearAllMocks();
    loggerErrorSpy.mockRestore();
    loggerWarnSpy.mockRestore();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  describe("onModuleInit", () => {
    it("should call setupConsumers", async () => {
      // Spy on the private method
      const setupConsumersSpy = jest.spyOn(service as any, "setupConsumers");

      await service.onModuleInit();

      expect(setupConsumersSpy).toHaveBeenCalled();
    });
  });

  describe("setupConsumers", () => {
    it("should not subscribe to any topics when no providers with kafka:subscribe metadata are found", async () => {
      // Spy on the private method
      const subscribeToTopicSpy = jest.spyOn(
        service as any,
        "subscribeToTopic"
      );

      await service.onModuleInit();

      expect(mockDiscoveryService.getProviders).toHaveBeenCalled();
      expect(subscribeToTopicSpy).not.toHaveBeenCalled();
    });

    it("should skip providers without instances and methods without metadata", async () => {
      const mockInstance = {
        undecoratedMethod: jest.fn(),
      };

      (mockDiscoveryService.getProviders as jest.Mock).mockReturnValue([
        { instance: null },
        { instance: mockInstance },
      ]);
      (mockMetadataScanner.getAllMethodNames as jest.Mock).mockReturnValue([
        "undecoratedMethod",
      ]);
      (mockReflector.get as jest.Mock).mockReturnValue(null);

      await service.onModuleInit();

      expect(require("kafkajs").Kafka().consumer).not.toHaveBeenCalled();
    });

    it("should throw when a decorated handler has no group id", async () => {
      class MissingGroupConsumer {
        handle() {}
      }
      const mockInstance = new MissingGroupConsumer();
      (service as any).options = {
        brokers: ["localhost:9092"],
        consumer: {},
      };
      (mockDiscoveryService.getProviders as jest.Mock).mockReturnValue([
        { instance: mockInstance },
      ]);
      (mockMetadataScanner.getAllMethodNames as jest.Mock).mockReturnValue([
        "handle",
      ]);
      (mockReflector.get as jest.Mock).mockReturnValue({ topic: "events" });

      await expect(service.onModuleInit()).rejects.toThrow(
        "requires a groupId"
      );
    });

    it("should subscribe to topics when providers with kafka metadata are found", async () => {
      // Mock a provider with a method decorated with kafka:subscribe
      const mockCallback = jest.fn();
      const mockInstance = {
        testMethod: mockCallback,
      };

      // Update mocks to simulate finding a decorated method
      (mockDiscoveryService.getProviders as jest.Mock).mockReturnValue([
        { instance: mockInstance },
      ]);

      (mockMetadataScanner.getAllMethodNames as jest.Mock).mockReturnValue([
        "testMethod",
      ]);

      const mockMetadata = {
        topic: "test-topic",
        groupId: "test-group",
        options: { autoOffsetReset: "earliest" },
      };

      (mockReflector.get as jest.Mock).mockReturnValue(mockMetadata);

      await service.onModuleInit();

      const consumer = require("kafkajs").Kafka().consumer();
      expect(consumer.connect).toHaveBeenCalled();
      expect(consumer.subscribe).toHaveBeenCalledWith({ topic: "test-topic" });
      expect(consumer.run).toHaveBeenCalledWith({
        eachMessage: expect.any(Function),
      });
    });

    it("should share one consumer for multiple handlers with the same group and options", async () => {
      class MultiConsumer {
        firstMethod() {}
        secondMethod() {}
      }
      const mockInstance = new MultiConsumer();

      (mockDiscoveryService.getProviders as jest.Mock).mockReturnValue([
        { instance: mockInstance },
      ]);
      (mockMetadataScanner.getAllMethodNames as jest.Mock).mockReturnValue([
        "firstMethod",
        "secondMethod",
      ]);
      (mockReflector.get as jest.Mock).mockImplementation((_key, methodRef) => {
        if (methodRef === Object.getPrototypeOf(mockInstance).firstMethod) {
          return { topic: "user-events", groupId: "shared-group" };
        }
        return { topic: "order-events", groupId: "shared-group" };
      });

      await service.onModuleInit();

      const kafka = require("kafkajs").Kafka();
      expect(kafka.consumer).toHaveBeenCalledTimes(1);
      const consumer = kafka.consumer.mock.results[0].value;
      expect(consumer.subscribe).toHaveBeenCalledWith({ topic: "user-events" });
      expect(consumer.subscribe).toHaveBeenCalledWith({
        topic: "order-events",
      });
    });
  });

  describe("subscribeToTopic", () => {
    it("should create a consumer and subscribe to the topic", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const callback = jest.fn();
      const options = { autoOffsetReset: "earliest" };

      // Call the private method directly
      await (service as any).subscribeToTopic(
        topic,
        groupId,
        callback,
        options
      );

      // Get the mock kafka instance
      const kafka = require("kafkajs").Kafka();

      // Verify the consumer was created with correct options
      expect(kafka.consumer).toHaveBeenCalledWith({
        groupId,
        autoOffsetReset: "earliest",
      });

      // Get the mock consumer instance
      const consumer = kafka.consumer();

      // Verify the consumer methods were called
      expect(consumer.connect).toHaveBeenCalled();
      expect(consumer.subscribe).toHaveBeenCalledWith({ topic });
      expect(consumer.run).toHaveBeenCalledWith({
        eachMessage: expect.any(Function),
      });
    });

    it("should handle message processing", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const callback = jest.fn().mockResolvedValue(undefined);

      // Call the private method directly
      await (service as any).subscribeToTopic(topic, groupId, callback);

      // Get the mock consumer instance
      const consumer = require("kafkajs").Kafka().consumer();

      // Get the eachMessage callback
      const eachMessage = consumer.run.mock.calls[0][0].eachMessage;

      // Mock payload
      const payload = {
        topic,
        partition: 0,
        message: { value: Buffer.from("test message") },
      };

      // Call the eachMessage callback
      await eachMessage(payload);

      expect(callback).toHaveBeenCalledWith(payload);
    });

    it("should handle errors in message processing", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const error = new Error("Processing error");
      const callback = jest.fn().mockRejectedValue(error);

      // Call the private method directly
      await (service as any).subscribeToTopic(topic, groupId, callback);

      // Get the mock consumer instance
      const consumer = require("kafkajs").Kafka().consumer();

      // Get the eachMessage callback
      const eachMessage = consumer.run.mock.calls[0][0].eachMessage;

      // Mock payload
      const payload = {
        topic,
        partition: 0,
        message: { value: Buffer.from("test message") },
      };

      await expect(eachMessage(payload)).rejects.toThrow(
        "Error processing Kafka message"
      );

      expect(callback).toHaveBeenCalledWith(payload);
    });

    it("should publish failed messages to a DLQ when configured", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const error = new Error("Processing error");
      const callback = jest.fn().mockRejectedValue(error);

      await (service as any).subscribeToTopic(topic, groupId, callback, {
        dlqTopic: "dead-letter-topic",
      });

      const consumer = require("kafkajs").Kafka().consumer();
      const eachMessage = consumer.run.mock.calls[0][0].eachMessage;
      const payload = {
        topic,
        partition: 0,
        message: {
          key: Buffer.from("test-key"),
          offset: "42",
          value: Buffer.from("test message"),
        },
      };

      await eachMessage(payload);

      expect(mockKafkaService.send).toHaveBeenCalledWith("dead-letter-topic", [
        expect.objectContaining({
          key: Buffer.from("test-key"),
          headers: expect.objectContaining({
            "x-original-topic": topic,
            "x-original-offset": "42",
          }),
        }),
      ]);
    });

    it("should retry failed handlers with object retry options", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const callback = jest
        .fn()
        .mockRejectedValueOnce(new Error("temporary failure"))
        .mockResolvedValueOnce(undefined);

      await (service as any).subscribeToTopic(topic, groupId, callback, {
        retry: { retries: 1, delay: 0, factor: 2 },
      });

      const consumer = require("kafkajs").Kafka().consumer();
      const eachMessage = consumer.run.mock.calls[0][0].eachMessage;
      const payload = {
        topic,
        partition: 0,
        message: { value: Buffer.from("test message") },
      };

      await eachMessage(payload);

      expect(callback).toHaveBeenCalledTimes(2);
    });

    it("should publish null message values and string errors to a DLQ", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const callback = jest.fn().mockRejectedValue("string failure");

      await (service as any).subscribeToTopic(topic, groupId, callback, {
        dlqTopic: "dead-letter-topic",
      });

      const consumer = require("kafkajs").Kafka().consumer();
      const eachMessage = consumer.run.mock.calls[0][0].eachMessage;

      await eachMessage({
        topic,
        partition: 0,
        message: {
          offset: "43",
          value: null,
        },
      });

      const dlqMessage = (mockKafkaService.send as jest.Mock).mock
        .calls[0][1][0];
      expect(JSON.parse(dlqMessage.value)).toEqual(
        expect.objectContaining({
          error: "string failure",
          value: null,
        })
      );
    });
  });

  describe("onModuleDestroy", () => {
    it("should disconnect all consumers", async () => {
      // Manually set some consumers
      const consumer1 = require("kafkajs").Kafka().consumer();
      const consumer2 = require("kafkajs").Kafka().consumer();

      // Set the consumers in the service (accessing private property)
      Object.defineProperty(service, "consumers", {
        value: [consumer1, consumer2],
        writable: true,
      });

      await service.onModuleDestroy();

      // Verify all consumers were disconnected
      expect(consumer1.disconnect).toHaveBeenCalled();
      expect(consumer2.disconnect).toHaveBeenCalled();
    });

    it("should log and continue when a consumer disconnect fails", async () => {
      const consumer = require("kafkajs").Kafka().consumer();
      consumer.disconnect.mockRejectedValueOnce(new Error("disconnect failed"));
      Object.defineProperty(service, "consumers", {
        value: [consumer],
        writable: true,
      });

      await service.onModuleDestroy();

      expect(loggerWarnSpy).toHaveBeenCalledWith(
        "Failed to disconnect Kafka consumer: disconnect failed"
      );
    });
  });
});
