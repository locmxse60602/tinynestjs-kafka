import {
  AvroKafkaDeserializer,
  AvroKafkaSerializer,
  JsonKafkaDeserializer,
  JsonKafkaSerializer,
} from "../src/serializers";

describe("Kafka serializers", () => {
  it("should serialize and deserialize JSON values", async () => {
    const serializer = new JsonKafkaSerializer();
    const deserializer = new JsonKafkaDeserializer();
    const value = { id: "event-1", active: true };

    const serialized = await serializer.serialize(value);
    const deserialized = await deserializer.deserialize(serialized);

    expect(Buffer.isBuffer(serialized)).toBe(true);
    expect(deserialized).toEqual(value);
  });

  it("should delegate Avro serialization to the schema registry", async () => {
    const registry = {
      encode: jest.fn().mockResolvedValue(Buffer.from("encoded")),
      decode: jest.fn().mockResolvedValue({ id: "event-1" }),
    };
    const serializer = new AvroKafkaSerializer(registry as any, 10);
    const deserializer = new AvroKafkaDeserializer(registry as any);

    await expect(serializer.serialize({ id: "event-1" })).resolves.toEqual(
      Buffer.from("encoded")
    );
    await expect(
      deserializer.deserialize(Buffer.from("encoded"))
    ).resolves.toEqual({ id: "event-1" });
    expect(registry.encode).toHaveBeenCalledWith(10, { id: "event-1" });
    expect(registry.decode).toHaveBeenCalledWith(Buffer.from("encoded"));
  });
});
