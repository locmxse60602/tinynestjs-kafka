import { Test, TestingModule } from "@nestjs/testing";
import { KafkaTransactionService } from "../src/kafka-transaction.service";
import { KafkaService } from "../src/kafka.service";
import { KAFKA_MODULE_OPTIONS } from "../src/constants";

describe("KafkaTransactionService", () => {
  let service: KafkaTransactionService;
  let mockKafkaService: Partial<KafkaService>;
  let mockTransaction;
  let mockProducer;

  beforeEach(async () => {
    // Create mock transaction
    mockTransaction = {
      send: jest.fn().mockResolvedValue([]),
      commit: jest.fn().mockResolvedValue(undefined),
      abort: jest.fn().mockResolvedValue(undefined),
    };

    // Create mock producer with transaction method
    mockProducer = {
      connect: jest.fn().mockResolvedValue(undefined),
      disconnect: jest.fn().mockResolvedValue(undefined),
      transaction: jest.fn().mockResolvedValue(mockTransaction),
    };

    // Create mock KafkaService
    mockKafkaService = {
      createProducer: jest.fn().mockReturnValue(mockProducer),
    };

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        KafkaTransactionService,
        {
          provide: KafkaService,
          useValue: mockKafkaService,
        },
        {
          provide: KAFKA_MODULE_OPTIONS,
          useValue: {
            brokers: ["localhost:9092"],
          },
        },
      ],
    }).compile();

    service = module.get<KafkaTransactionService>(KafkaTransactionService);
  });

  afterEach(() => {
    jest.clearAllMocks();
  });

  it("should be defined", () => {
    expect(service).toBeDefined();
  });

  it("should create a transactional producer in constructor", () => {
    // Verify that the KafkaService's createProducer was called with correct options
    expect(mockKafkaService.createProducer).toHaveBeenCalledWith({
      transactionalId: "tinynestjs-transactional-producer",
      maxInFlightRequests: 1,
      idempotent: true,
    });
  });

  it("should not connect the transactional producer during module initialization", async () => {
    expect(typeof (service as any).onModuleInit).toBe("undefined");
    expect(mockProducer.connect).not.toHaveBeenCalled();
  });

  it("should disconnect the transactional producer only after it was used", async () => {
    await service.runInTransaction(jest.fn().mockResolvedValue(undefined));
    await service.onModuleDestroy();

    expect(mockProducer.connect).toHaveBeenCalled();
    expect(mockProducer.disconnect).toHaveBeenCalled();
  });

  it("should skip disconnect when the transactional producer was not connected", async () => {
    await service.onModuleDestroy();

    expect(mockProducer.disconnect).not.toHaveBeenCalled();
  });

  describe("runInTransaction", () => {
    it("should successfully run callback in a transaction and commit", async () => {
      // Mock callback that will be executed in the transaction
      const mockCallback = jest.fn().mockImplementation(async (tx) => {
        // Send a message in the transaction
        await tx.send({
          topic: "test-topic",
          messages: [{ value: "test-message" }],
        });
      });

      // Run the transaction
      await service.runInTransaction(mockCallback);

      expect(mockProducer.connect).toHaveBeenCalled();

      // Verify transaction was created
      expect(mockProducer.transaction).toHaveBeenCalled();

      // Verify callback was called with transaction object
      expect(mockCallback).toHaveBeenCalledWith(
        expect.objectContaining({
          send: expect.any(Function),
        })
      );

      // Verify transaction.send was called by the callback
      expect(mockTransaction.send).toHaveBeenCalledWith({
        topic: "test-topic",
        messages: [{ value: "test-message" }],
      });

      // Verify transaction was committed
      expect(mockTransaction.commit).toHaveBeenCalled();

      // Verify transaction was not aborted
      expect(mockTransaction.abort).not.toHaveBeenCalled();
    });

    it("should not reconnect when already connected before running a transaction", async () => {
      await service.runInTransaction(jest.fn().mockResolvedValue(undefined));
      mockProducer.connect.mockClear();

      await service.runInTransaction(jest.fn().mockResolvedValue(undefined));

      expect(mockProducer.connect).not.toHaveBeenCalled();
      expect(mockTransaction.commit).toHaveBeenCalled();
    });

    it("should abort transaction if callback throws an error", async () => {
      // Mock error
      const mockError = new Error("Transaction failed");

      // Mock callback that will throw an error
      const mockCallback = jest.fn().mockImplementation(() => {
        throw mockError;
      });

      // Run the transaction and expect it to throw
      await expect(service.runInTransaction(mockCallback)).rejects.toThrow(
        mockError
      );

      // Verify transaction was created
      expect(mockProducer.transaction).toHaveBeenCalled();

      // Verify callback was called
      expect(mockCallback).toHaveBeenCalled();

      // Verify transaction was aborted
      expect(mockTransaction.abort).toHaveBeenCalled();

      // Verify transaction was not committed
      expect(mockTransaction.commit).not.toHaveBeenCalled();
    });

    it("should preserve the original error when abort also fails", async () => {
      const mockError = new Error("Transaction failed");
      mockTransaction.abort.mockRejectedValueOnce(new Error("Abort failed"));

      await expect(
        service.runInTransaction(
          jest.fn().mockImplementation(() => {
            throw mockError;
          })
        )
      ).rejects.toThrow(mockError);
    });
  });
});
