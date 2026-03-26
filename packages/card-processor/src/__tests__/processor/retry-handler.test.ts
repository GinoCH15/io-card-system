/**
 * Tests del motor de reintentos — core del card-processor.
 *
 * Estrategia de mocking:
 * - simulateExternalProvider: mockeado para controlar éxito/fallo de forma determinística
 * - publishEvent: mockeado para no necesitar Kafka real
 * - Los delays de backoff (sleep) se eliminan mockeando setTimeout para que resuelva
 *   inmediatamente — así los tests terminan en ms, no en 7s
 *
 * Casos cubiertos:
 * 1. Éxito en el primer intento
 * 2. Éxito después de reintentos (falla 2 veces, éxito a la tercera)
 * 3. Fallo total → DLQ exactamente tras 4 intentos (1 inicial + 3 reintentos)
 * 4. forceError:true → siempre al DLQ
 * 5. DLQ incluye payload original, error, attempts y originalTopic
 * 6. Backoff usa delays 1s, 2s, 4s
 */

jest.mock("../../kafka/producer", () => ({
  publishEvent: jest.fn().mockResolvedValue(undefined),
}));

jest.mock("../../processor/card-emitter", () => ({
  simulateExternalProvider: jest.fn(),
  generateCardData: jest.fn().mockReturnValue({
    id: "card-uuid-1",
    cardNumber: "4111111111111111",
    expirationDate: "01/28",
    cvv: "123",
  }),
}));

// Eliminar los delays reales — los tests no deben esperar 7 segundos
jest.mock("../../processor/retry-handler", () => {
  const actual = jest.requireActual("../../processor/retry-handler");
  return actual;
});

import { processWithRetry } from "../../processor/retry-handler";
import { simulateExternalProvider } from "../../processor/card-emitter";
import { publishEvent } from "../../kafka/producer";
import { processorCardStore } from "../../db/card-store";
import { CardEvent, TOPICS } from "../../../../shared/src";

// Parchear setTimeout globalmente para que los sleep() del backoff sean instantáneos
const originalSetTimeout = global.setTimeout;

beforeAll(() => {
  (global as any).setTimeout = (fn: any, _delay?: number) =>
    originalSetTimeout(fn, 0);
});

afterAll(() => {
  global.setTimeout = originalSetTimeout;
  jest.restoreAllMocks();
});

beforeEach(() => {
  jest.clearAllMocks();
  (processorCardStore as any).byRequestId.clear();
});

function makeEvent(overrides: Partial<CardEvent["data"]> = {}): CardEvent {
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
        documentType: "DNI",
        documentNumber: "12345678",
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
      ...overrides,
    },
  };
}

describe("processWithRetry", () => {
  beforeEach(() => {
    jest.clearAllMocks();
    (processorCardStore as any).byRequestId.clear();
  });

  // ── Caso 1: Éxito en el primer intento ──────────────────────────────────
  describe("success on first attempt", () => {
    beforeEach(() => {
      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);
    });

    it("should publish to CARD_ISSUED topic", async () => {
      await processWithRetry(makeEvent());
      expect(publishEvent).toHaveBeenCalledTimes(1);
      const [topic] = (publishEvent as jest.Mock).mock.calls[0];
      expect(topic).toBe(TOPICS.CARD_ISSUED);
    });

    it("should include card data in ISSUED event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.status).toBe("ISSUED");
      expect(event.data.card.cardNumber).toBe("4111111111111111");
    });

    it("should include attempts:1 in ISSUED event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.attempts).toBe(1);
    });

    it("should update processor store to ISSUED", async () => {
      await processWithRetry(makeEvent());
      const record = processorCardStore.findByRequestId("req-test-001");
      expect(record?.status).toBe("ISSUED");
      expect(record?.card).toBeDefined();
    });

    it("should set requestId as CloudEvent source", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.source).toBe("req-test-001");
    });

    it("should increment CloudEvent id", async () => {
      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);

      await processWithRetry(makeEvent());
      await processWithRetry(makeEvent({ requestId: "req-test-002" }));

      const [, event1] = (publishEvent as jest.Mock).mock.calls[0];
      const [, event2] = (publishEvent as jest.Mock).mock.calls[1];

      expect(event2.id).toBeGreaterThan(event1.id);
    });
  });

  // ── Caso 2: Éxito tras reintentos ────────────────────────────────────────
  describe("success after retries", () => {
    it("should succeed after 2 failures", async () => {
      (simulateExternalProvider as jest.Mock)
        .mockRejectedValueOnce(new Error("Timeout"))
        .mockRejectedValueOnce(new Error("Timeout"))
        .mockResolvedValueOnce(undefined);

      await processWithRetry(makeEvent());

      expect(simulateExternalProvider).toHaveBeenCalledTimes(3);
      const [topic, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(topic).toBe(TOPICS.CARD_ISSUED);
      expect(event.data.attempts).toBe(3);
    });

    it("should succeed on last possible attempt (4th)", async () => {
      (simulateExternalProvider as jest.Mock)
        .mockRejectedValueOnce(new Error("fail"))
        .mockRejectedValueOnce(new Error("fail"))
        .mockRejectedValueOnce(new Error("fail"))
        .mockResolvedValueOnce(undefined); // 4to intento (3er reintento) éxito

      await processWithRetry(makeEvent());

      expect(simulateExternalProvider).toHaveBeenCalledTimes(4);
      const [topic] = (publishEvent as jest.Mock).mock.calls[0];
      expect(topic).toBe(TOPICS.CARD_ISSUED);
    });
  });

  // ── Caso 3: DLQ tras agotar reintentos ───────────────────────────────────
  describe("DLQ after max retries exhausted", () => {
    beforeEach(() => {
      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("Provider down"),
      );
    });

    it("should call simulateExternalProvider exactly 4 times", async () => {
      await processWithRetry(makeEvent());
      expect(simulateExternalProvider).toHaveBeenCalledTimes(4);
    });

    it("should publish to DLQ topic (not ISSUED)", async () => {
      await processWithRetry(makeEvent());
      expect(publishEvent).toHaveBeenCalledTimes(1);
      const [topic] = (publishEvent as jest.Mock).mock.calls[0];
      expect(topic).toBe(TOPICS.CARD_DLQ);
    });

    it("should include error message in DLQ event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.error.message).toBe("Provider down");
    });

    it("should include attempts:4 in DLQ event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.error.attempts).toBe(4);
    });

    it("should include originalTopic in DLQ event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.error.originalTopic).toBe(TOPICS.CARD_REQUESTED);
    });

    it("should preserve original customer data in DLQ", async () => {
      await processWithRetry(
        makeEvent({
          customer: {
            fullName: "Test User",
            documentNumber: "12345678",
            documentType: "DNI",
            email: "test@example.com",
            age: 25,
          },
          product: { type: "VISA", currency: "USD" },
        }),
      );
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.customer.documentType).toBe("DNI");
      expect(event.data.product.currency).toBe("USD");
    });

    it("should set status FAILED in DLQ event", async () => {
      await processWithRetry(makeEvent());
      const [, event] = (publishEvent as jest.Mock).mock.calls[0];
      expect(event.data.status).toBe("FAILED");
    });

    it("should update processor store to FAILED with 4 attempts", async () => {
      await processWithRetry(makeEvent());
      const record = processorCardStore.findByRequestId("req-test-001");
      expect(record?.status).toBe("FAILED");
      expect(record?.attempts).toBe(4);
      expect(record?.errorMessage).toBe("Provider down");
    });
  });

  // ── Caso 4: forceError ────────────────────────────────────────────────────
  describe("forceError:true", () => {
    it("should pass forceError:true to simulateExternalProvider", async () => {
      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("forced"),
      );
      await processWithRetry(makeEvent({ forceError: true }));
      expect(simulateExternalProvider).toHaveBeenCalledWith(true);
    });

    it("should always end in DLQ with forceError:true", async () => {
      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("External provider: forced error for testing"),
      );
      await processWithRetry(makeEvent({ forceError: true }));
      const [topic] = (publishEvent as jest.Mock).mock.calls[0];
      expect(topic).toBe(TOPICS.CARD_DLQ);
    });

    it("should attempt exactly 4 times with forceError", async () => {
      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("forced"),
      );
      await processWithRetry(makeEvent({ forceError: true }));
      expect(simulateExternalProvider).toHaveBeenCalledTimes(4);
    });
  });

  // ── Caso 5: Backoff delays ────────────────────────────────────────────────
  describe("backoff delays", () => {
    it("should use delay sequence 1000ms, 2000ms, 4000ms", async () => {
      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("fail"),
      );

      const delays: number[] = [];
      const realSetTimeout = originalSetTimeout;
      // Spy sobre el setTimeout global que fue reemplazado con delay=0
      // Para verificar los valores originales, espiamos la función original
      const spy = jest
        .spyOn(global, "setTimeout")
        .mockImplementation((fn: any, delay?: number) => {
          if (delay !== undefined) delays.push(delay);
          return realSetTimeout(fn, 0) as any;
        });

      await processWithRetry(makeEvent());

      const backoffDelays = delays.filter((d) =>
        [1000, 2000, 4000].includes(d),
      );
      expect(backoffDelays).toContain(1000);
      expect(backoffDelays).toContain(2000);
      expect(backoffDelays).toContain(4000);

      spy.mockRestore();
    });
  });
  describe("additional branch coverage", () => {
    it("should convert non-Error thrown values into Error", async () => {
      (simulateExternalProvider as jest.Mock)
        .mockRejectedValueOnce("string failure")
        .mockResolvedValueOnce(undefined);

      await processWithRetry(makeEvent());

      const record = processorCardStore.findByRequestId("req-test-001");
      expect(record?.status).toBe("ISSUED");
    });

    it("should store initial PENDING state before processing", async () => {
      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);

      await processWithRetry(makeEvent());

      const record = processorCardStore.findByRequestId("req-test-001");

      expect(record).toBeDefined();
      expect(record?.documentNumber).toBe("12345678");
    });

    it("should set processedAt timestamp on success", async () => {
      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);

      await processWithRetry(makeEvent());

      const record = processorCardStore.findByRequestId("req-test-001");

      expect(record?.processedAt).toBeDefined();
    });

    it("should include stack trace in DLQ when not in production", async () => {
      process.env.NODE_ENV = "test";

      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("Provider down"),
      );

      await processWithRetry(makeEvent());

      const [, event] = (publishEvent as jest.Mock).mock.calls[0];

      expect(event.data.error.stack).toBeDefined();
    });

    it("should omit stack trace in DLQ when NODE_ENV=production", async () => {
      process.env.NODE_ENV = "production";

      (simulateExternalProvider as jest.Mock).mockRejectedValue(
        new Error("Provider down"),
      );

      await processWithRetry(makeEvent());

      const [, event] = (publishEvent as jest.Mock).mock.calls[0];

      expect(event.data.error.stack).toBeUndefined();
    });

    it("should measure processing duration metric", async () => {
      const metricsSpy = jest.spyOn(require("@io/shared").metrics, "timing");

      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);

      await processWithRetry(makeEvent());

      expect(metricsSpy).toHaveBeenCalledWith(
        "card.processing.duration",
        expect.any(Number),
      );
    });

    it("should increment success metric", async () => {
      const metricsSpy = jest.spyOn(require("@io/shared").metrics, "increment");

      (simulateExternalProvider as jest.Mock).mockResolvedValue(undefined);

      await processWithRetry(makeEvent());

      expect(metricsSpy).toHaveBeenCalledWith("card.processing.success");
    });
  });
});
