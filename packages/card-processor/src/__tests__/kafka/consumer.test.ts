/**
 * Tests del consumer principal del card-processor.
 *
 * Este consumer es el punto de entrada de todos los eventos de solicitud.
 * Casos críticos cubiertos:
 * 1. Configuración correcta (groupId, autoCommit:false, maxInFlightRequests:1)
 * 2. Suscripción al tópico correcto
 * 3. Mensajes válidos → processWithRetry + commit offset+1
 * 4. Mensajes vacíos → commit sin procesar
 * 5. Mensajes malformados → commit sin crash (poison pill)
 * 6. Error catastrófico en processWithRetry → NO commit (mensaje se reprocesa)
 * 7. Heartbeat se llama antes de procesar (previene rebalanceo)
 * 8. Disconnect limpio
 */

// ── Mocks de KafkaJS ──────────────────────────────────────────────────────────
const mockCommitOffsets = jest.fn().mockResolvedValue(undefined);
const mockConnect = jest.fn().mockResolvedValue(undefined);
const mockDisconnect = jest.fn().mockResolvedValue(undefined);
const mockSubscribe = jest.fn().mockResolvedValue(undefined);
const mockHeartbeat = jest.fn().mockResolvedValue(undefined);
const mockFatal = jest.fn();

jest.mock("@io/shared", () => {
  const actual = jest.requireActual("@io/shared");
  return {
    ...actual,
    createLogger: () => ({
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      fatal: mockFatal,
    }),
    metrics: {
      increment: jest.fn(),
      timing: jest.fn(),
    },
  };
});

let capturedEachMessage: ((payload: any) => Promise<void>) | null = null;

const mockRun = jest.fn().mockImplementation(async ({ eachMessage }: any) => {
  capturedEachMessage = eachMessage;
});

const mockConsumer = {
  connect: mockConnect,
  disconnect: mockDisconnect,
  subscribe: mockSubscribe,
  run: mockRun,
  commitOffsets: mockCommitOffsets,
};

const mockKafkaConsumer = jest.fn().mockReturnValue(mockConsumer);
jest.mock("kafkajs", () => ({
  Kafka: jest.fn().mockReturnValue({ consumer: mockKafkaConsumer }),
}));

// ── Mock de processWithRetry ──────────────────────────────────────────────────
const mockProcessWithRetry = jest.fn().mockResolvedValue(undefined);
jest.mock("../../processor/retry-handler", () => ({
  processWithRetry: mockProcessWithRetry,
}));

import { startConsumer, disconnectConsumer } from "../../kafka/consumer";
import { CardEvent, TOPICS } from "@io/shared";

function makeEvent(): CardEvent {
  return {
    id: 1,
    specversion: "1.0",
    source: "req-test-001",
    type: TOPICS.CARD_REQUESTED,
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
      requestId: "req-test-001",
      status: "PENDING",
      forceError: false,
    },
  };
}

function makePayload(event: CardEvent | null, offset = "3") {
  return {
    topic: TOPICS.CARD_REQUESTED,
    partition: 0,
    message: {
      value: event ? Buffer.from(JSON.stringify(event)) : null,
      offset,
    },
    heartbeat: mockHeartbeat,
  };
}

describe("card-processor — Kafka Consumer", () => {
  beforeEach(async () => {
    jest.clearAllMocks();
    capturedEachMessage = null;
    mockRun.mockImplementation(async ({ eachMessage }: any) => {
      capturedEachMessage = eachMessage;
    });
    await startConsumer();
  });

  afterEach(async () => {
    await disconnectConsumer();
  });

  // ── Configuración ─────────────────────────────────────────────────────────
  describe("setup", () => {
    it("should connect on start", () => {
      expect(mockConnect).toHaveBeenCalledTimes(1);
    });

    it("should subscribe to CARD_REQUESTED topic", () => {
      expect(mockSubscribe).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_REQUESTED }),
      );
    });

    it("should subscribe with fromBeginning: false", () => {
      expect(mockSubscribe).toHaveBeenCalledWith(
        expect.objectContaining({ fromBeginning: false }),
      );
    });

    it("should run with autoCommit: false", () => {
      expect(mockRun.mock.calls[0][0].autoCommit).toBe(false);
    });

    it("should use groupId card-processor-group", () => {
      expect(mockKafkaConsumer).toHaveBeenCalledWith(
        expect.objectContaining({ groupId: "card-processor-group" }),
      );
    });

    it("should set maxInFlightRequests: 1 for ordered processing", () => {
      expect(mockKafkaConsumer).toHaveBeenCalledWith(
        expect.objectContaining({ maxInFlightRequests: 1 }),
      );
    });
  });

  // ── Flujo normal ──────────────────────────────────────────────────────────
  describe("eachMessage — valid event", () => {
    it("should call processWithRetry with the parsed event", async () => {
      const event = makeEvent();
      await capturedEachMessage!(makePayload(event));
      expect(mockProcessWithRetry).toHaveBeenCalledWith(
        expect.objectContaining({ source: "req-test-001" }),
      );
    });

    it("should call heartbeat before processing", async () => {
      const heartbeatCallOrder: string[] = [];
      mockHeartbeat.mockImplementationOnce(async () => {
        heartbeatCallOrder.push("heartbeat");
      });
      mockProcessWithRetry.mockImplementationOnce(async () => {
        heartbeatCallOrder.push("process");
      });

      await capturedEachMessage!(makePayload(makeEvent()));

      expect(heartbeatCallOrder).toEqual(["heartbeat", "process"]);
    });

    it("should commit offset+1 after successful processing", async () => {
      await capturedEachMessage!(makePayload(makeEvent(), "5"));
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "6" }),
      ]);
    });

    it("should commit with correct topic and partition", async () => {
      await capturedEachMessage!({
        ...makePayload(makeEvent(), "0"),
        topic: "io.card.requested.v1",
        partition: 2,
      });
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({
          topic: "io.card.requested.v1",
          partition: 2,
        }),
      ]);
    });

    it("should pass forceError flag to processWithRetry", async () => {
      const event = makeEvent();
      event.data.forceError = true;
      await capturedEachMessage!(makePayload(event));
      expect(mockProcessWithRetry).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({ forceError: true }),
        }),
      );
    });
  });

  // ── Mensajes vacíos ───────────────────────────────────────────────────────
  describe("eachMessage — empty message", () => {
    it("should commit without calling processWithRetry", async () => {
      await capturedEachMessage!(makePayload(null, "2"));
      expect(mockCommitOffsets).toHaveBeenCalledTimes(1);
      expect(mockProcessWithRetry).not.toHaveBeenCalled();
    });

    it("should commit with offset+1 even for empty messages", async () => {
      await capturedEachMessage!(makePayload(null, "9"));
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "10" }),
      ]);
    });
  });

  // ── Mensajes malformados (poison pill) ────────────────────────────────────
  describe("eachMessage — malformed message", () => {
    it("should not throw on invalid JSON", async () => {
      const payload = {
        ...makePayload(null, "1"),
        message: { value: Buffer.from("{INVALID_JSON"), offset: "1" },
        heartbeat: mockHeartbeat,
      };
      await expect(capturedEachMessage!(payload)).resolves.not.toThrow();
    });

    it("should commit malformed message to prevent infinite reprocessing", async () => {
      const payload = {
        ...makePayload(null, "1"),
        message: { value: Buffer.from("not-json"), offset: "1" },
        heartbeat: mockHeartbeat,
      };
      await capturedEachMessage!(payload);
      expect(mockCommitOffsets).toHaveBeenCalledTimes(1);
    });

    it("should NOT call processWithRetry for malformed messages", async () => {
      const payload = {
        ...makePayload(null),
        message: { value: Buffer.from('{"bad": '), offset: "0" },
        heartbeat: mockHeartbeat,
      };
      await capturedEachMessage!(payload);
      expect(mockProcessWithRetry).not.toHaveBeenCalled();
    });
  });

  // ── Error catastrófico ────────────────────────────────────────────────────
  describe("eachMessage — unexpected error in processWithRetry", () => {
    it("should NOT commit offset when processWithRetry throws", async () => {
      mockProcessWithRetry.mockRejectedValueOnce(
        new Error("Catastrophic failure"),
      );
      await capturedEachMessage!(makePayload(makeEvent()));
      expect(mockCommitOffsets).not.toHaveBeenCalled();
    });

    it("should not re-throw — consumer must stay alive", async () => {
      mockProcessWithRetry.mockRejectedValueOnce(new Error("Fatal"));
      await expect(
        capturedEachMessage!(makePayload(makeEvent())),
      ).resolves.not.toThrow();
    });
  });

  // ── Disconnect ────────────────────────────────────────────────────────────
  describe("disconnectConsumer", () => {
    it("should call consumer.disconnect()", async () => {
      await disconnectConsumer();
      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });

    it("should be idempotent — safe to call twice", async () => {
      await disconnectConsumer();
      await disconnectConsumer();
      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });
  });

  describe("thrown Erros", () => {
    it("should stringify non-Error thrown values", async () => {
      mockProcessWithRetry.mockRejectedValueOnce("boom");

      await capturedEachMessage!(makePayload(makeEvent()));

      expect(mockFatal).toHaveBeenCalledWith(
        expect.objectContaining({
          requestId: "req-test-001",
          error: "boom",
        }),
        expect.any(String),
      );

      expect(mockCommitOffsets).not.toHaveBeenCalled();
    });
    it("should stringify thrown objects", async () => {
      mockProcessWithRetry.mockRejectedValueOnce({ reason: "bad" });

      await capturedEachMessage!(makePayload(makeEvent()));

      expect(mockFatal).toHaveBeenCalledWith(
        expect.objectContaining({
          error: "[object Object]",
        }),
        expect.any(String),
      );
    });
  });
});
