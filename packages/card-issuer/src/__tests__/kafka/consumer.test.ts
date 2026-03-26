/**
 * Tests del consumer de resultados del card-issuer.
 *
 * Este consumer es crítico: es quien transiciona el estado de las
 * solicitudes de PENDING a ISSUED o FAILED en el store del issuer.
 * Sin él, todas las consultas GET /cards/:id quedan en PENDING para siempre.
 *
 * Estrategia:
 * - Mockear KafkaJS y capturar el callback eachMessage
 * - Invocarlo directamente con mensajes sintéticos
 * - Verificar que el store del issuer se actualiza correctamente
 * - Verificar que el commit se llama en el caso correcto (offset+1)
 * - Verificar que NO se commitea ante errores de store
 */

// ── Mocks de KafkaJS ──────────────────────────────────────────────────────────
const mockCommitOffsets = jest.fn().mockResolvedValue(undefined);
const mockConnect = jest.fn().mockResolvedValue(undefined);
const mockDisconnect = jest.fn().mockResolvedValue(undefined);
const mockSubscribe = jest.fn().mockResolvedValue(undefined);

// Capturamos el callback de eachMessage para invocarlo en tests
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

// ── Mocks del store del issuer ───────────────────────────────────────────────
const mockUpdateStatus = jest.fn().mockReturnValue(true);
jest.mock("../../db/card-store", () => ({
  cardStore: {
    updateStatus: mockUpdateStatus,
    findByDocument: jest.fn(),
    findByRequestId: jest.fn(),
    save: jest.fn(),
    findAll: jest.fn().mockReturnValue([]),
    count: jest.fn().mockReturnValue(0),
  },
}));

import {
  startResultConsumer,
  disconnectResultConsumer,
} from "../../kafka/consumer";
import { TOPICS, CardEvent } from "@io/shared";

// Helper: construir payload de KafkaJS para eachMessage
function makePayload(event: CardEvent | null, offset = "5") {
  const value = event ? Buffer.from(JSON.stringify(event)) : null;
  return {
    topic: TOPICS.CARD_ISSUED,
    partition: 0,
    message: { value, offset },
  };
}

function makeIssuedEvent(requestId = "req-001"): CardEvent {
  return {
    id: 2,
    specversion: "1.0",
    source: requestId,
    type: TOPICS.CARD_ISSUED,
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
      requestId,
      status: "ISSUED",
      attempts: 1,
      card: {
        id: "card-uuid-1",
        cardNumber: "4111111111111111",
        expirationDate: "01/28",
        cvv: "123",
      },
    },
  };
}

function makeDlqEvent(requestId = "req-002"): CardEvent {
  return {
    id: 3,
    specversion: "1.0",
    source: requestId,
    type: TOPICS.CARD_DLQ,
    time: "2024-01-01T00:00:00.000Z",
    datacontenttype: "application/json",
    data: {
      customer: {
        fullName: "John Doe",
        documentNumber: "87654321",
        documentType: "DNI",
        email: "test@example.com",
        age: 25,
      },
      product: {
        type: "VISA",
        currency: "PEN",
      },
      requestId,
      status: "FAILED",
      error: {
        message: "Provider unavailable",
        attempts: 4,
        failedAt: "2024-01-01T00:00:00.000Z",
        originalTopic: TOPICS.CARD_REQUESTED,
      },
    },
  };
}

describe("card-issuer — Kafka Result Consumer", () => {
  beforeEach(async () => {
    jest.clearAllMocks();
    capturedEachMessage = null;
    mockRun.mockImplementation(async ({ eachMessage }: any) => {
      capturedEachMessage = eachMessage;
    });
    await startResultConsumer();
  });

  afterEach(async () => {
    await disconnectResultConsumer();
  });

  // ── Configuración ─────────────────────────────────────────────────────────
  describe("setup", () => {
    it("should connect the consumer on start", () => {
      expect(mockConnect).toHaveBeenCalledTimes(1);
    });

    it("should subscribe to CARD_ISSUED topic", () => {
      expect(mockSubscribe).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_ISSUED }),
      );
    });

    it("should subscribe to CARD_DLQ topic", () => {
      expect(mockSubscribe).toHaveBeenCalledWith(
        expect.objectContaining({ topic: TOPICS.CARD_DLQ }),
      );
    });

    it("should subscribe with fromBeginning: false", () => {
      const calls = mockSubscribe.mock.calls;
      calls.forEach(([opts]) => {
        expect(opts.fromBeginning).toBe(false);
      });
    });

    it("should run with autoCommit: false", () => {
      const runOpts = mockRun.mock.calls[0][0];
      expect(runOpts.autoCommit).toBe(false);
    });

    it("should use a distinct groupId from the processor", () => {
      expect(mockKafkaConsumer).toHaveBeenCalledWith(
        expect.objectContaining({ groupId: "card-issuer-result-group" }),
      );
    });
  });

  // ── Procesamiento de evento ISSUED ────────────────────────────────────────
  describe("eachMessage — CARD_ISSUED event", () => {
    it("should update store to ISSUED with card data", async () => {
      const event = makeIssuedEvent("req-001");
      await capturedEachMessage!(makePayload(event));

      expect(mockUpdateStatus).toHaveBeenCalledWith(
        "req-001",
        expect.objectContaining({
          status: "ISSUED",
          card: event.data.card,
          attempts: 1,
        }),
      );
    });

    it("should commit offset after successful ISSUED update", async () => {
      await capturedEachMessage!(makePayload(makeIssuedEvent(), "5"));
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "6" }), // offset+1
      ]);
    });

    it("should commit with offset = message.offset + 1", async () => {
      await capturedEachMessage!(makePayload(makeIssuedEvent(), "10"));
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "11" }),
      ]);
    });

    it("should use event.data.attempts from the event", async () => {
      const event = makeIssuedEvent();
      event.data.attempts = 3; // llegó en el tercer intento
      await capturedEachMessage!(makePayload(event));

      expect(mockUpdateStatus).toHaveBeenCalledWith(
        expect.any(String),
        expect.objectContaining({ attempts: 3 }),
      );
    });

    it("should default attempts to 1 if not present in event", async () => {
      const event = makeIssuedEvent();
      delete event.data.attempts;
      await capturedEachMessage!(makePayload(event));

      expect(mockUpdateStatus).toHaveBeenCalledWith(
        expect.any(String),
        expect.objectContaining({ attempts: 1 }),
      );
    });
    it("should ignore ISSUED event when requestId not found in store", async () => {
      mockUpdateStatus.mockReturnValueOnce(false);

      const event = makeIssuedEvent("missing-id");

      await capturedEachMessage!(makePayload(event));

      expect(mockUpdateStatus).toHaveBeenCalled();

      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "6" }),
      ]);
    });
  });

  // ── Procesamiento de evento DLQ ───────────────────────────────────────────
  describe("eachMessage — CARD_DLQ event", () => {
    it("should update store to FAILED with error message", async () => {
      const event = makeDlqEvent("req-002");
      const payload = { ...makePayload(event), topic: TOPICS.CARD_DLQ };
      await capturedEachMessage!(payload);

      expect(mockUpdateStatus).toHaveBeenCalledWith(
        "req-002",
        expect.objectContaining({
          status: "FAILED",
          errorMessage: "Provider unavailable",
          attempts: 4,
        }),
      );
    });

    it("should commit offset after FAILED update", async () => {
      const payload = {
        ...makePayload(makeDlqEvent(), "7"),
        topic: TOPICS.CARD_DLQ,
      };
      await capturedEachMessage!(payload);
      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "8" }),
      ]);
    });

    it("should use default error message when error.message missing", async () => {
      const event = makeDlqEvent();
      delete event.data.error;
      const payload = { ...makePayload(event), topic: TOPICS.CARD_DLQ };
      await capturedEachMessage!(payload);

      expect(mockUpdateStatus).toHaveBeenCalledWith(
        expect.any(String),
        expect.objectContaining({
          status: "FAILED",
          errorMessage: "Processing failed after max retries",
        }),
      );
    });
    it("should ignore DLQ event when requestId not found in store", async () => {
      mockUpdateStatus.mockReturnValueOnce(false);

      const event = makeDlqEvent("missing-id");

      const payload = {
        ...makePayload(event),
        topic: TOPICS.CARD_DLQ,
      };

      await capturedEachMessage!(payload);

      expect(mockUpdateStatus).toHaveBeenCalled();

      expect(mockCommitOffsets).toHaveBeenCalledWith([
        expect.objectContaining({ offset: "6" }),
      ]);
    });
  });

  // ── Mensajes vacíos y malformados ─────────────────────────────────────────
  describe("eachMessage — edge cases", () => {
    it("should commit and skip empty messages without calling updateStatus", async () => {
      await capturedEachMessage!(makePayload(null, "3"));
      expect(mockCommitOffsets).toHaveBeenCalledTimes(1);
      expect(mockUpdateStatus).not.toHaveBeenCalled();
    });

    it("should commit and skip malformed JSON without crashing", async () => {
      const payload = {
        topic: TOPICS.CARD_ISSUED,
        partition: 0,
        message: { value: Buffer.from("NOT_VALID_JSON{{{"), offset: "2" },
      };
      await expect(capturedEachMessage!(payload)).resolves.not.toThrow();
      expect(mockCommitOffsets).toHaveBeenCalledTimes(1);
      expect(mockUpdateStatus).not.toHaveBeenCalled();
    });

    it("should NOT commit when store.updateStatus throws", async () => {
      mockUpdateStatus.mockImplementationOnce(() => {
        throw new Error("DB exploded");
      });
      await capturedEachMessage!(makePayload(makeIssuedEvent()));
      expect(mockCommitOffsets).not.toHaveBeenCalled();
    });
  });

  // ── disconnectResultConsumer ──────────────────────────────────────────────
  describe("disconnectResultConsumer", () => {
    it("should call consumer.disconnect()", async () => {
      await disconnectResultConsumer();
      expect(mockDisconnect).toHaveBeenCalledTimes(1);
    });

    it("should be safe to call multiple times", async () => {
      await disconnectResultConsumer();
      await disconnectResultConsumer(); // segunda llamada no debe lanzar
      expect(mockDisconnect).toHaveBeenCalledTimes(1); // solo se llama una vez (singleton)
    });
  });
});
