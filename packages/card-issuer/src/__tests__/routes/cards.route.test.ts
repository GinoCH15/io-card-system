/**
 * Tests de integración del endpoint POST /cards/issue y GET /cards/:requestId.
 *
 * Usamos supertest para hacer requests HTTP reales contra la app Express,
 * mockeando Kafka (publishEvent) para no necesitar un broker real.
 *
 * ¿Por qué mockear Kafka y no el store?
 * Queremos testear la lógica real del route: validación, unicidad,
 * persistencia. Kafka es una dependencia externa — su comportamiento
 * se testea en tests de integración separados.
 */
import request from "supertest";
import express from "express";
import { CardRecord, cardStore } from "../../db/card-store";

jest.mock("uuid", () => ({
  v4: jest.fn(),
}));
import { v4 as uuidv4 } from "uuid";

// Mock Kafka producer — no necesitamos un broker real para unit tests
jest.mock("../../kafka/producer", () => ({
  publishEvent: jest.fn().mockResolvedValue(undefined),
  getProducer: jest.fn().mockResolvedValue({}),
  disconnectProducer: jest.fn().mockResolvedValue(undefined),
}));

import { publishEvent } from "../../kafka/producer";
import cardsRouter from "../../routes/cards.route";
import { errorHandler } from "../../middleware/error-handler";

// Construir app mínima para testing
function buildApp() {
  const app = express();
  app.use(express.json());
  app.use("/cards", cardsRouter);
  app.use(errorHandler);
  return app;
}

const VALID_BODY = {
  customer: {
    fullName: "joven cliente5",
    documentType: "DNI",
    documentNumber: "12345678",
    email: "test@example.com",
    age: 25,
  },
  product: {
    type: "VISA",
    currency: "PEN",
  },
  forceError: false,
};
describe("POST /cards/issue", () => {
  beforeAll(() => {
    jest.useFakeTimers().setSystemTime(new Date("2026-03-14T16:04:13.535Z"));
  });
  beforeEach(() => {
    (cardStore as any).byDocument.clear();
    (cardStore as any).byRequestId.clear();
    jest.clearAllMocks();
  });
  afterAll(() => {
    jest.useRealTimers();
  });
  // ── 202 Accepted ──────────────────────────────────────────────────────────
  it("should return 202 with requestId and PENDING status", async () => {
    (uuidv4 as jest.Mock).mockReturnValue(
      "aa27aefd-ed4a-4453-a102-24770927f01c",
    );
    const res = await request(buildApp()).post("/cards/issue").send(VALID_BODY);
    expect(res.status).toBe(202);
    expect(res.body.status).toBe("PENDING");
    expect(res.body.requestId).toBeDefined();
    expect(typeof res.body.requestId).toBe("string");
  });

  it("should persist the record in the store", async () => {
    await request(buildApp()).post("/cards/issue").send(VALID_BODY);
    expect(cardStore.count()).toBe(1);
    expect(cardStore.findByDocument("DNI", "12345678")).toBeDefined();
  });

  it("should publish event to Kafka", async () => {
    (uuidv4 as jest.Mock).mockReturnValue(
      "aa27aefd-ed4a-4453-a102-24770927f01c",
    );

    await request(buildApp()).post("/cards/issue").send(VALID_BODY);
    expect(publishEvent).toHaveBeenCalledTimes(1);
    expect(publishEvent).toHaveBeenCalledWith("io.card.requested.v1", {
      data: {
        customer: {
          age: 25,
          documentNumber: "12345678",
          documentType: "DNI",
          email: "test@example.com",
          fullName: "joven cliente5",
        },
        forceError: false,
        product: { currency: "PEN", type: "VISA" },
        requestId: "aa27aefd-ed4a-4453-a102-24770927f01c",
        status: "PENDING",
      },
      datacontenttype: "application/json",
      id: 3,
      source: "aa27aefd-ed4a-4453-a102-24770927f01c",
      specversion: "1.0",
      time: "2026-03-14T16:04:13.535Z",
      type: "io.card.requested.v1",
    });
  });

  it("should persist BEFORE publishing to Kafka", async () => {
    // Verificar el orden: save → publishEvent
    const saveOrder: string[] = [];
    const originalSave = cardStore.save.bind(cardStore);
    jest.spyOn(cardStore, "save").mockImplementation((record: CardRecord) => {
      saveOrder.push("save");
      return originalSave(record);
    });
    (publishEvent as jest.Mock).mockImplementation(async () => {
      saveOrder.push("publish");
    });

    await request(buildApp()).post("/cards/issue").send(VALID_BODY);

    expect(saveOrder).toEqual(["save", "publish"]);
    jest.restoreAllMocks();
  });

  it("should set forceError:false by default in the published event", async () => {
    await request(buildApp()).post("/cards/issue").send(VALID_BODY);
    const [, event] = (publishEvent as jest.Mock).mock.calls[0];
    expect(event.data.forceError).toBe(false);
  });

  it("should pass forceError:true through to Kafka event", async () => {
    await request(buildApp())
      .post("/cards/issue")
      .send({ ...VALID_BODY, forceError: true });
    const [, event] = (publishEvent as jest.Mock).mock.calls[0];
    expect(event.data.forceError).toBe(true);
  });

  // ── 409 Conflict — unicidad ───────────────────────────────────────────────
  it("should return 409 on duplicate documentType", async () => {
    const app = buildApp();
    await request(app).post("/cards/issue").send(VALID_BODY);
    const res = await request(app).post("/cards/issue").send(VALID_BODY);

    expect(res.status).toBe(409);
    expect(res.body.error).toBe("CARD_ALREADY_EXISTS");
    expect(res.body.existingRequestId).toBeDefined();
  });

  it("should NOT publish to Kafka on duplicate", async () => {
    const app = buildApp();
    await request(app).post("/cards/issue").send(VALID_BODY);
    jest.clearAllMocks();
    await request(app).post("/cards/issue").send(VALID_BODY);
    expect(publishEvent).not.toHaveBeenCalled();
  });

  it("should return existing requestId in 409 response", async () => {
    const app = buildApp();
    const first = await request(app).post("/cards/issue").send(VALID_BODY);
    const second = await request(app).post("/cards/issue").send(VALID_BODY);

    expect(second.body.existingRequestId).toBe(first.body.requestId);
  });

  // ── 400 Bad Request — validaciones ───────────────────────────────────────
  it("should return 400 for invalid DNI", async () => {
    const res = await request(buildApp())
      .post("/cards/issue")
      .send({
        ...VALID_BODY,
        customer: { ...VALID_BODY.customer, documentType: "ABCD1234" },
      });
    expect(res.status).toBe(400);
    expect(res.body.error).toBe("VALIDATION_ERROR");
  });

  it("should return 400 for age under 18", async () => {
    const res = await request(buildApp())
      .post("/cards/issue")
      .send({ ...VALID_BODY, customer: { ...VALID_BODY.customer, age: 17 } });
    expect(res.status).toBe(400);
    expect(res.body.details).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ field: "customer.age" }),
      ]),
    );
  });

  it("should return 400 for invalid currency EUR", async () => {
    const res = await request(buildApp())
      .post("/cards/issue")
      .send({
        ...VALID_BODY,
        product: { ...VALID_BODY.product, currency: "EUR" },
      });
    expect(res.status).toBe(400);
  });

  it("should return 400 for type MASTERCARD", async () => {
    const res = await request(buildApp())
      .post("/cards/issue")
      .send({
        ...VALID_BODY,
        product: { ...VALID_BODY.product, type: "MASTERCARD" },
      });
    expect(res.status).toBe(400);
  });

  it("should return 400 for empty body", async () => {
    const res = await request(buildApp()).post("/cards/issue").send({});
    expect(res.status).toBe(400);
    expect(res.body.error).toBe("VALIDATION_ERROR");
  });

  it("should list all field errors when multiple fields are invalid", async () => {
    const res = await request(buildApp())
      .post("/cards/issue")
      .send({
        customer: {
          documentType: "ABC",
          email: "bad",
          age: 10,
        },
        product: {
          type: "AMEX",
          currency: "EUR",
        },
      });
    expect(res.status).toBe(400);
    expect(res.body.details.length).toBeGreaterThanOrEqual(5);
  });
});

describe("GET /cards/:requestId", () => {
  beforeEach(() => {
    (cardStore as any).byDocument.clear();
    (cardStore as any).byRequestId.clear();
  });

  it("should return 404 for unknown requestId", async () => {
    const res = await request(buildApp()).get("/cards/non-existent-id");
    expect(res.status).toBe(404);
    expect(res.body.error).toBe("NOT_FOUND");
  });

  it("should return PENDING status for a just-issued request", async () => {
    const postRes = await request(buildApp())
      .post("/cards/issue")
      .send(VALID_BODY);
    const { requestId } = postRes.body;

    const getRes = await request(buildApp()).get(`/cards/${requestId}`);
    expect(getRes.status).toBe(200);
    expect(getRes.body.status).toBe("PENDING");
  });

  it("should return ISSUED status after store update", async () => {
    const app = buildApp();
    const postRes = await request(app).post("/cards/issue").send(VALID_BODY);
    const { requestId } = postRes.body;

    cardStore.updateStatus(requestId, {
      status: "ISSUED",
      card: {
        id: "card-1",
        cardNumber: "4111111111111111",
        expirationDate: "01/28",
        cvv: "123",
      },
      attempts: 1,
    });

    const getRes = await request(app).get(`/cards/${requestId}`);
    expect(getRes.status).toBe(200);
    expect(getRes.body.status).toBe("ISSUED");
    expect(getRes.body.card).toBeDefined();
  });

  it("should mask cardNumber in response", async () => {
    const app = buildApp();
    const postRes = await request(app).post("/cards/issue").send(VALID_BODY);
    cardStore.updateStatus(postRes.body.requestId, {
      status: "ISSUED",
      card: {
        id: "card-1",
        cardNumber: "4111111111111111",
        expirationDate: "01/28",
        cvv: "123",
      },
    });

    const getRes = await request(app).get(`/cards/${postRes.body.requestId}`);
    expect(getRes.body.card.cardNumber).toMatch(/^\*+/);
    expect(getRes.body.card.cardNumber).toContain("1111");
    expect(getRes.body.card.cardNumber).not.toContain("4111111111111111");
  });

  it("should NEVER expose CVV in response — PCI DSS", async () => {
    const app = buildApp();
    const postRes = await request(app).post("/cards/issue").send(VALID_BODY);
    cardStore.updateStatus(postRes.body.requestId, {
      status: "ISSUED",
      card: {
        id: "card-1",
        cardNumber: "4111111111111111",
        expirationDate: "01/28",
        cvv: "999",
      },
    });

    const getRes = await request(app).get(`/cards/${postRes.body.requestId}`);
    const body = JSON.stringify(getRes.body);
    expect(getRes.body.card.cvv).toBeUndefined();
    expect(getRes.body.card).not.toHaveProperty("cvv");
  });

  it("should include errorMessage when card processing fails", async () => {
    const app = buildApp();

    const postRes = await request(app).post("/cards/issue").send(VALID_BODY);

    cardStore.updateStatus(postRes.body.requestId, {
      status: "FAILED",
      errorMessage: "Issuer rejected the request",
    });

    const getRes = await request(app).get(`/cards/${postRes.body.requestId}`);

    expect(getRes.status).toBe(200);
    expect(getRes.body.status).toBe("FAILED");
    expect(getRes.body.errorMessage).toBe("Issuer rejected the request");
  });
});

describe("GET /cards", () => {
  beforeEach(() => {
    (cardStore as any).byDocument.clear();
    (cardStore as any).byRequestId.clear();
    jest.clearAllMocks();
  });

  it("should return total:0 and empty records when store is empty", async () => {
    const res = await request(buildApp()).get("/cards");
    expect(res.status).toBe(200);
    expect(res.body.total).toBe(0);
    expect(res.body.records).toEqual([]);
  });

  it("should return all records with correct count", async () => {
    const app = buildApp();
    await request(app).post("/cards/issue").send(VALID_BODY);
    await request(app)
      .post("/cards/issue")
      .send({
        ...VALID_BODY,
        customer: { ...VALID_BODY.customer, documentType: "87654321" },
      });

    const res = await request(app).get("/cards");
    expect(res.status).toBe(200);
    expect(res.body.total).toBe(1);
    expect(res.body.records).toHaveLength(1);
  });
});
