import * as publicApi from "../src";

describe("public API", () => {
  it("should export the main module, services, decorators, and constants", () => {
    expect(publicApi.KafkaModule).toBeDefined();
    expect(publicApi.KafkaService).toBeDefined();
    expect(publicApi.KafkaConsumerService).toBeDefined();
    expect(publicApi.KafkaReplyService).toBeDefined();
    expect(publicApi.KafkaTransactionService).toBeDefined();
    expect(publicApi.SubscribeTo).toBeDefined();
    expect(publicApi.SubcribeTo).toBe(publicApi.SubscribeTo);
    expect(publicApi.KAFKA_MODULE_OPTIONS).toBeDefined();
  });
});
