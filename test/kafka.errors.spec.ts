import { KafkaConnectionError } from "../src/errors";

describe("Kafka errors", () => {
  it("should preserve connection error metadata", () => {
    const originalError = new Error("broker unavailable");
    const error = new KafkaConnectionError("Unable to connect", originalError);

    expect(error).toBeInstanceOf(Error);
    expect(error.name).toBe("KafkaConnectionError");
    expect(error.message).toBe("Unable to connect");
    expect(error.originalError).toBe(originalError);
  });
});
