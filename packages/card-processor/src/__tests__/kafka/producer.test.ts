/**
 * Tests del productor Kafka del card-processor.
 *
 * Verifica la misma configuración de garantías que el issuer:
 * idempotent, sin auto-create, GZIP, key = requestId.
 */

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

import {
  getProducer,
  publishEvent,
  disconnectProducer,
} from "../../kafka/producer";
import { CardEvent, TOPICS } from "@io/shared";

function makeEvent(): CardEvent {
  return {
    id: 1,
    specversion: "1.0",
    source: "req-proc-001",
    type: TOPICS.CARD_ISSUED,
    time: "2024-01-01T00:00:00.000Z",
    datacontenttype: "application/json",
    data: {
      customer: {
        fullName: "Test User",
        documentNumber: "12345678",
        documentType: "DNI",
        email: "test@example.com",
        age: 25,
      },
      product: {
        type: "VISA",
        currency: "PEN",
      },
      requestId: "req-proc-001",
      status: "ISSUED",
      card: {
        id: "card-1",
        cardNumber: "4111111111111111",
        expirationDate: "01/28",
        cvv: "123",
      },
    },
  };
}

beforeEach(async () => {
  jest.clearAllMocks();
  await disconnectProducer();
});

describe("card-processor — Kafka Producer", () => {
  describe("getProducer", () => {
    it("should use clientId card-processor-producer", async () => {
      const { Kafka } = require("kafkajs");
      await getProducer();
      expect(Kafka).toHaveBeenCalledWith(
        expect.objectContaining({ clientId: "card-processor-producer" }),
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

    it("should connect once and reuse the instance (singleton)", async () => {
      const p1 = await getProducer();
      const p2 = await getProducer();
      expect(p1).toBe(p2);
      expect(mockConnect).toHaveBeenCalledTimes(1);
    });
  });

  describe("publishEvent", () => {
    it("should send to the correct topic", async () => {
      await publishEvent(TOPICS.CARD_ISSUED, makeEvent());
      expect(mockSend).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_ISSUED }),
      );
    });

    it("should publish to DLQ topic when given DLQ topic", async () => {
      const dlqEvent = { ...makeEvent(), type: TOPICS.CARD_DLQ };
      await publishEvent(TOPICS.CARD_DLQ, dlqEvent);
      expect(mockSend).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_DLQ }),
      );
    });

    it("should use requestId as message key", async () => {
      await publishEvent(TOPICS.CARD_ISSUED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      expect(messages[0].key).toBe("req-proc-001");
    });

    it("should serialize full event in message value", async () => {
      const event = makeEvent();
      await publishEvent(TOPICS.CARD_ISSUED, event);
      const { messages } = mockSend.mock.calls[0][0];
      const parsed = JSON.parse(messages[0].value);
      expect(parsed.source).toBe("req-proc-001");
      expect(parsed.data.status).toBe("ISSUED");
      expect(parsed.data.card).toBeDefined();
    });

    it("should include all required headers", async () => {
      await publishEvent(TOPICS.CARD_ISSUED, makeEvent());
      const { messages } = mockSend.mock.calls[0][0];
      const headers = messages[0].headers;
      expect(headers["content-type"]).toBe("application/json");
      expect(headers["event-type"]).toBe(TOPICS.CARD_ISSUED);
      expect(headers["event-source"]).toBe("req-proc-001");
      expect(headers["event-time"]).toBeDefined();
    });

    it("should use GZIP compression", async () => {
      await publishEvent(TOPICS.CARD_ISSUED, makeEvent());
      expect(mockSend.mock.calls[0][0].compression).toBe(2);
    });

    it("should propagate errors from the broker", async () => {
      mockSend.mockRejectedValueOnce(new Error("Network error"));
      await expect(
        publishEvent(TOPICS.CARD_ISSUED, makeEvent()),
      ).rejects.toThrow("Network error");
    });
  });

  describe("disconnectProducer", () => {
    it("should disconnect the producer", async () => {
      await getProducer();
      await disconnectProducer();
      expect(mockDisconnect).toHaveBeenCalledTimes(2);
    });

    it("should not throw if called before getProducer", async () => {
      await expect(disconnectProducer()).resolves.not.toThrow();
    });
  });
});
