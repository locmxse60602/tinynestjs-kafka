import { Test, TestingModule } from "@nestjs/testing";
import { KafkaConsumerService } from "../src/kafka-consumer.service";
import { KafkaModuleOptions } from "../src/interfaces/kafka-options.interface";
import { DiscoveryService, MetadataScanner, Reflector } from "@nestjs/core";
import { Inject } from "@nestjs/common";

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

// Create a test class that extends KafkaConsumerService for dependency injection
class TestKafkaConsumerService extends KafkaConsumerService {
  constructor(
    @Inject("TINYNESTJS_KAFKA_MODULE_OPTIONS") options: KafkaModuleOptions,
    discoveryService: DiscoveryService,
    metadataScanner: MetadataScanner,
    reflector: Reflector
  ) {
    super(options, discoveryService, metadataScanner, reflector);
  }
}

describe("KafkaConsumerService", () => {
  let service: KafkaConsumerService;
  let mockOptions: KafkaModuleOptions;
  let mockDiscoveryService: Partial<DiscoveryService>;
  let mockMetadataScanner: Partial<MetadataScanner>;
  let mockReflector: Partial<Reflector>;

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

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        {
          provide: KafkaConsumerService,
          useClass: TestKafkaConsumerService,
        },
        {
          provide: "TINYNESTJS_KAFKA_MODULE_OPTIONS",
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
      ],
    }).compile();

    service = module.get<KafkaConsumerService>(KafkaConsumerService);
  });

  afterEach(() => {
    jest.clearAllMocks();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  describe("onModuleInit", () => {
    it("should call setupConsumers", async () => {
      // Spy on the private method
      const setupConsumersSpy = jest.spyOn(
        service as any,
        "setupConsumers"
      );
      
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

    it("should subscribe to topics when providers with kafka:subscribe metadata are found", async () => {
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
      
      // Spy on the private method
      const subscribeToTopicSpy = jest.spyOn(
        service as any,
        "subscribeToTopic"
      );
      
      await service.onModuleInit();
      
      expect(subscribeToTopicSpy).toHaveBeenCalledWith(
        mockMetadata.topic,
        mockMetadata.groupId,
        expect.any(Function),
        mockMetadata.options
      );
    });
  });

  describe("subscribeToTopic", () => {
    it("should create a consumer and subscribe to the topic", async () => {
      const topic = "test-topic";
      const groupId = "test-group";
      const callback = jest.fn();
      const options = { autoOffsetReset: "earliest" };
      
      // Call the private method directly
      await (service as any).subscribeToTopic(topic, groupId, callback, options);
      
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
      // Mock console.error
      const consoleErrorSpy = jest
        .spyOn(console, "error")
        .mockImplementation(() => {});
      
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
      
      // Call the eachMessage callback
      await eachMessage(payload);
      
      expect(callback).toHaveBeenCalledWith(payload);
      expect(consoleErrorSpy).toHaveBeenCalledWith(
        `Error processing message from topic ${topic}`,
        error
      );
      
      // Restore console.error
      consoleErrorSpy.mockRestore();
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
  });
});
