/**
 * Tests del productor Kafka del card-issuer.
 *
 * Estrategia: mockear KafkaJS completo para verificar:
 * 1. Configuración correcta (idempotent, allowAutoTopicCreation)
 * 2. Patrón singleton — una sola conexión reutilizada
 * 3. Estructura del mensaje publicado (key, value, headers)
 * 4. Compresión GZIP activa
 * 5. Graceful disconnect
 */

// ── Mock de KafkaJS ──────────────────────────────────────────────────────────
const mockSend = jest.fn().mockResolvedValue(undefined);
const mockConnect = jest.fn().mockResolvedValue(undefined);
const mockDisconnect = jest.fn().mockResolvedValue(undefined);

const mockProducer = {
  connect: mockConnect,
  disconnect: mockDisconnect,
  send: mockSend,
};

const mockKafkaProducer = jest.fn().mockReturnValue(mockProducer);
const mockKafka = jest.fn().mockReturnValue({ producer: mockKafkaProducer });

jest.mock("kafkajs", () => ({
  Kafka: mockKafka,
  CompressionTypes: { GZIP: 2 },
}));

// Importar DESPUÉS del mock para que el módulo use el mock
import {
  getProducer,
  publishEvent,
  disconnectProducer,
  createKafkaClient,
} from "../../kafka/producer";
import { CardEvent, TOPICS } from "@io/shared";

function makeEvent(): CardEvent {
  return {
    id: 1,
    specversion: "1.0",
    source: "req-abc-123",
    type: TOPICS.CARD_REQUESTED,
    time: "2024-01-01T00:00:00.000Z",
    datacontenttype: "application/json",
    data: {
      customer: {
        fullName: "John Doe",
        documentNumber: "12345678",
        documentType: "DNI",
        email: "test@example.com",
        age: 25,
      },
      product: {
        type: "VISA",
        currency: "PEN",
      },
      requestId: "req-abc-123",
      status: "PENDING",
    },
  };
}

beforeEach(async () => {
  jest.clearAllMocks();
  await disconnectProducer();
});

describe("Kafka Producer", () => {
  it("should create Kafka client with default broker", () => {
    delete process.env.KAFKA_BROKER;

    createKafkaClient();

    expect(mockKafka).toHaveBeenCalledWith(
      expect.objectContaining({
        brokers: ["localhost:9092"],
      }),
    );
  });
});

describe("card-issuer — Kafka Producer", () => {
  beforeEach(async () => {
    jest.clearAllMocks();
    // Resetear el singleton entre tests
    jest.requireActual("../../kafka/producer") as any;
    // Forzar reset del producer singleton via módulo
    jest.isolateModules(() => {});
    await disconnectProducer(); // reset singleton
  });

  // ── getProducer ────────────────────────────────────────────────────────────
  describe("getProducer", () => {
    it("should create Kafka client with correct broker from env", async () => {
      process.env.KAFKA_BROKER = "test-broker:9092";
      await getProducer();
      expect(mockKafka).toHaveBeenCalledWith(
        expect.objectContaining({
          clientId: "card-issuer",
          brokers: ["test-broker:9092"],
        }),
      );
      delete process.env.KAFKA_BROKER;
    });

    it("should default to localhost:9092 when KAFKA_BROKER not set", async () => {
      delete process.env.KAFKA_BROKER;
      await getProducer();
      expect(mockKafka).toHaveBeenCalledWith(
        expect.objectContaining({ brokers: ["localhost:9092"] }),
      );
    });

    it("should configure producer with idempotent: true", async () => {
      await getProducer();
      expect(mockKafkaProducer).toHaveBeenCalledWith(
        expect.objectContaining({ idempotent: true }),
      );
    });

    it("should configure producer with allowAutoTopicCreation: false", async () => {
      await getProducer();
      expect(mockKafkaProducer).toHaveBeenCalledWith(
        expect.objectContaining({ allowAutoTopicCreation: false }),
      );
    });

    it("should call connect() on the producer", async () => {
      await getProducer();
      expect(mockConnect).toHaveBeenCalledTimes(1);
    });

    it("should return the same instance on multiple calls (singleton)", async () => {
      const p1 = await getProducer();
      const p2 = await getProducer();
      expect(p1).toBe(p2);
      // connect solo se llama una vez — no en cada llamada
      expect(mockConnect).toHaveBeenCalledTimes(1);
    });
  });

  // ── publishEvent ──────────────────────────────────────────────────────────
  describe("publishEvent", () => {
    it("should call producer.send with the correct topic", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      expect(mockSend).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_REQUESTED }),
      );
    });

    it("should use requestId as message key for partition ordering", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages[0].key).toBe("req-abc-123");
    });

    it("should serialize event as JSON in message value", async () => {
      const event = makeEvent();
      await publishEvent(TOPICS.CARD_REQUESTED, event);
      const { messages } = mockSend.mock.calls[0][0];
      const parsed = JSON.parse(messages[0].value);
      expect(parsed.source).toBe("req-abc-123");
      expect(parsed.type).toBe(TOPICS.CARD_REQUESTED);
    });

    it("should set event-type header for routing/filtering", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages[0].headers["event-type"]).toBe(TOPICS.CARD_REQUESTED);
    });

    it("should set event-source header matching requestId", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages[0].headers["event-source"]).toBe("req-abc-123");
    });

    it("should set content-type header to application/json", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages[0].headers["content-type"]).toBe("application/json");
    });

    it("should use GZIP compression", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const call = mockSend.mock.calls[0][0];
      expect(call.compression).toBe(2); // CompressionTypes.GZIP = 2
    });

    it("should send exactly one message per call", async () => {
      await publishEvent(TOPICS.CARD_REQUESTED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages).toHaveLength(1);
    });

    it("should propagate send errors to the caller", async () => {
      mockSend.mockRejectedValueOnce(new Error("Broker unavailable"));
      await expect(
        publishEvent(TOPICS.CARD_REQUESTED, makeEvent()),
      ).rejects.toThrow("Broker unavailable");
    });
  });

  // ── disconnectProducer ────────────────────────────────────────────────────
  describe("disconnectProducer", () => {
    it("should call disconnect on the producer", async () => {
      await getProducer(); // conectar primero
      await disconnectProducer();
      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });

    it("should not throw if called before connecting", async () => {
      await expect(disconnectProducer()).resolves.not.toThrow();
    });
  });
});
