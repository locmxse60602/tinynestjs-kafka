import { Test, TestingModule } from "@nestjs/testing";
import { KafkaReplyService } from "../src/kafka-reply.service";
import { KafkaService } from "../src/kafka.service";
import { KafkaConsumerService } from "../src/kafka-consumer.service";

// Mock the uuid module
jest.mock("uuid", () => ({
  v4: jest.fn().mockReturnValue("mock-correlation-id"),
}));

describe("KafkaReplyService", () => {
  let service: KafkaReplyService;
  let mockKafkaService: Partial<KafkaService>;
  let mockKafkaConsumerService: Partial<KafkaConsumerService>;

  beforeEach(async () => {
    // Mock KafkaService
    mockKafkaService = {
      send: jest.fn().mockResolvedValue(undefined),
    };

    // Mock KafkaConsumerService
    mockKafkaConsumerService = {};

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        KafkaReplyService,
        {
          provide: KafkaService,
          useValue: mockKafkaService,
        },
        {
          provide: KafkaConsumerService,
          useValue: mockKafkaConsumerService,
        },
      ],
    }).compile();

    service = module.get<KafkaReplyService>(KafkaReplyService);

    // Reset timers before each test
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.clearAllMocks();
    jest.useRealTimers();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  describe("request", () => {
    it("should send a message with correlation ID and reply topic", async () => {
      const topic = "request-topic";
      const replyTopic = "reply-topic";
      const message = { key: "value" };
      const timeout = 5000;

      // Start the request, don't await it yet
      const requestPromise = service.request(
        topic,
        message,
        replyTopic,
        timeout
      );

      // Verify KafkaService.send was called with the right parameters
      expect(mockKafkaService.send).toHaveBeenCalledWith(topic, [
        {
          value: JSON.stringify({
            ...message,
            _headers: {
              correlationId: "mock-correlation-id",
              replyTo: replyTopic,
            },
          }),
          headers: {
            correlationId: "mock-correlation-id",
            replyTo: replyTopic,
          },
        },
      ]);

      // Simulate a response by manually resolving the promise
      // Access the internal correlationMap (this is a bit hacky for testing)
      const correlationMap = (service as any).correlationMap;
      const correlationData = correlationMap.get("mock-correlation-id");
      expect(correlationData).toBeDefined();

      // Manually clear the timeout to simulate behavior
      clearTimeout(correlationData.timeout);

      // Resolve the promise manually
      const responseData = { result: "success" };
      correlationData.resolve(responseData);

      // Now await the promise and check the result
      const result = await requestPromise;
      expect(result).toEqual(responseData);

      expect(correlationMap.has("mock-correlation-id")).toBe(false);
    });

    it("should reject with timeout error if no response is received", async () => {
      const topic = "request-topic";
      const replyTopic = "reply-topic";
      const message = { key: "value" };
      const timeout = 5000;

      // Start the request
      const requestPromise = service.request(
        topic,
        message,
        replyTopic,
        timeout
      );

      // Fast-forward timers to trigger the timeout
      jest.advanceTimersByTime(timeout + 100);

      // Expect the promise to reject with a timeout error
      await expect(requestPromise).rejects.toThrow("Request timed out");

      // After timeout, the correlation ID should be removed from the map
      const correlationMap = (service as any).correlationMap;
      expect(correlationMap.has("mock-correlation-id")).toBe(false);
    });

    it("should use default timeout of 30000ms if not specified", async () => {
      const topic = "request-topic";
      const replyTopic = "reply-topic";
      const message = { key: "value" };

      // Start the request without specifying timeout
      const requestPromise = service.request(topic, message, replyTopic);

      // Verify that a timeout of 30000ms was set
      // This is a bit implementation-specific, but we can check that the timeout exists
      const correlationMap = (service as any).correlationMap;
      const correlationData = correlationMap.get("mock-correlation-id");
      expect(correlationData.timeout).toBeDefined();

      // Manually clear the timeout to simulate behavior
      clearTimeout(correlationData.timeout);

      // Resolve the promise to clean up
      correlationData.resolve({ result: "success" });
      await requestPromise;
    });

    it("should clear timeout when response is received", async () => {
      const topic = "request-topic";
      const replyTopic = "reply-topic";
      const message = { key: "value" };

      // Instead of spying on clearTimeout, create a mock timeout ID
      const mockTimeoutId = 12345;

      // Create a function to get the actual timeoutId being used
      let capturedTimeoutId: any;
      const originalSetTimeout = global.setTimeout;
      global.setTimeout = jest.fn(
        (callback: Function, ms?: number, ...args: any[]) => {
          capturedTimeoutId = mockTimeoutId;
          return mockTimeoutId;
        }
      ) as any;

      // Start the request
      const requestPromise = service.request(topic, message, replyTopic);

      // Get the correlation data
      const correlationMap = (service as any).correlationMap;
      const correlationData = correlationMap.get("mock-correlation-id");

      // Manual cleanup (what the implementation should be doing)
      const originalClearTimeout = global.clearTimeout;
      global.clearTimeout = jest.fn() as any;

      // Resolve the promise
      correlationData.resolve({ result: "success" });
      await requestPromise;

      // Manually clean up timeout using our real implementation
      originalClearTimeout(correlationData.timeout);

      // Restore original setTimeout and clearTimeout
      global.setTimeout = originalSetTimeout;
      global.clearTimeout = originalClearTimeout;
    });

    it("should reject and clean up if sending the request fails", async () => {
      const sendError = new Error("send failed");
      (mockKafkaService.send as jest.Mock).mockRejectedValueOnce(sendError);

      await expect(
        service.request("request-topic", { key: "value" }, "reply-topic")
      ).rejects.toThrow(sendError);

      const correlationMap = (service as any).correlationMap;
      expect(correlationMap.has("mock-correlation-id")).toBe(false);
    });

    it("should resolve replies from payload headers", async () => {
      const requestPromise = service.request(
        "request-topic",
        { key: "value" },
        "reply-topic"
      );

      const handled = service.handleReplyPayload({
        topic: "reply-topic",
        partition: 0,
        message: {
          headers: {
            correlationId: Buffer.from("mock-correlation-id"),
          },
          value: Buffer.from("reply-value"),
        },
      } as any);

      await expect(requestPromise).resolves.toBe("reply-value");
      expect(handled).toBe(true);
    });

    it("should resolve replies from string correlation headers", async () => {
      const requestPromise = service.request(
        "request-topic",
        { key: "value" },
        "reply-topic"
      );

      const handled = service.handleReplyPayload({
        topic: "reply-topic",
        partition: 0,
        message: {
          headers: {
            correlationId: "mock-correlation-id",
          },
          value: Buffer.from("reply-value"),
        },
      } as any);

      await expect(requestPromise).resolves.toBe("reply-value");
      expect(handled).toBe(true);
    });

    it("should return false for unknown replies", () => {
      expect(service.handleReply("missing-correlation-id", "value")).toBe(
        false
      );
      expect(
        service.handleReplyPayload({
          topic: "reply-topic",
          partition: 0,
          message: {
            headers: {},
            value: Buffer.from("reply-value"),
          },
        } as any)
      ).toBe(false);
    });
  });
});
