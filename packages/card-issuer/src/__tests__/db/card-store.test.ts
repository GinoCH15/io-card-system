/**
 * Tests del CardStore — la pieza más crítica del sistema.
 * La regla de negocio "un cliente = una tarjeta" se implementa aquí.
 */
import { cardStore, CardRecord } from "../../db/card-store";

function makeRecord(overrides: Partial<CardRecord> = {}): CardRecord {
  return {
    requestId: "req-001",
    documentType: "DNI",
    documentNumber: "12345678",
    email: "test@example.com",
    age: 25,
    type: "VISA",
    currency: "PEN",
    status: "PENDING",
    createdAt: "2024-01-01T00:00:00.000Z",
    updatedAt: "2024-01-01T00:00:00.000Z",
    attempts: 0,
    ...overrides,
  };
}

describe("CardStore", () => {
  beforeEach(() => {
    (cardStore as any).byDocument.clear();
    (cardStore as any).byRequestId.clear();
  });

  describe("save", () => {
    it("should save a record and increment count", () => {
      cardStore.save(makeRecord());
      expect(cardStore.count()).toBe(1);
    });

    it("should make record findable by documentType", () => {
      const record = makeRecord();
      cardStore.save(record);
      expect(cardStore.findByDocument("DNI", "12345678")).toEqual(record);
    });

    it("should make record findable by requestId", () => {
      const record = makeRecord();
      cardStore.save(record);
      expect(cardStore.findByRequestId("req-001")).toEqual(record);
    });

    it("should throw DUPLICATE_CARD on same documentType", () => {
      cardStore.save(makeRecord({ requestId: "req-001" }));
      expect(() =>
        cardStore.save(makeRecord({ requestId: "req-002" })),
      ).toThrow("DUPLICATE_CARD");
    });

    it("should throw even with different email and currency — DNI is the key", () => {
      cardStore.save(
        makeRecord({ requestId: "req-001", email: "a@a.com", currency: "PEN" }),
      );
      expect(() =>
        cardStore.save(
          makeRecord({
            requestId: "req-002",
            email: "b@b.com",
            currency: "USD",
          }),
        ),
      ).toThrow("DUPLICATE_CARD");
    });

    it("should allow different documentTypes", () => {
      cardStore.save(
        makeRecord({ requestId: "req-001", documentType: "11111111" }),
      );
      cardStore.save(
        makeRecord({ requestId: "req-002", documentType: "22222222" }),
      );
      expect(cardStore.count()).toBe(2);
    });
  });

  describe("findByDocument", () => {
    it("should return undefined for non-existent document", () => {
      expect(cardStore.findByDocument("DNI", "99999999")).toBeUndefined();
    });
  });

  describe("findByRequestId", () => {
    it("should return undefined for non-existent requestId", () => {
      expect(cardStore.findByRequestId("ghost-id")).toBeUndefined();
    });
  });

  describe("updateStatus", () => {
    it("should return false for unknown requestId", () => {
      expect(cardStore.updateStatus("ghost", { status: "ISSUED" })).toBe(false);
    });

    it("should update to ISSUED with card data", () => {
      cardStore.save(makeRecord());
      cardStore.updateStatus("req-001", {
        status: "ISSUED",
        attempts: 1,
        card: {
          id: "card-uuid",
          cardNumber: "4111111111111111",
          expirationDate: "01/28",
          cvv: "123",
        },
      });
      const rec = cardStore.findByRequestId("req-001")!;
      expect(rec.status).toBe("ISSUED");
      expect(rec.card?.cardNumber).toBe("4111111111111111");
    });

    it("should update to FAILED with error message", () => {
      cardStore.save(makeRecord());
      cardStore.updateStatus("req-001", {
        status: "FAILED",
        errorMessage: "Provider unavailable",
        attempts: 4,
      });
      const rec = cardStore.findByRequestId("req-001")!;
      expect(rec.status).toBe("FAILED");
      expect(rec.errorMessage).toBe("Provider unavailable");
      expect(rec.attempts).toBe(4);
    });

    it("should keep both indexes in sync after update", () => {
      cardStore.save(makeRecord({ documentType: "DNI" }));
      cardStore.updateStatus("req-001", { status: "ISSUED" });
      expect(cardStore.findByRequestId("req-001")?.status).toBe("ISSUED");
      expect(cardStore.findByDocument("DNI", "12345678")?.status).toBe(
        "ISSUED",
      );
    });

    it("should update updatedAt timestamp", () => {
      cardStore.save(makeRecord({ updatedAt: "2020-01-01T00:00:00.000Z" }));
      cardStore.updateStatus("req-001", { status: "ISSUED" });
      expect(cardStore.findByRequestId("req-001")?.updatedAt).not.toBe(
        "2020-01-01T00:00:00.000Z",
      );
    });
  });

  describe("findAll", () => {
    it("should return empty array when store is empty", () => {
      expect(cardStore.findAll()).toEqual([]);
    });

    it("should return all saved records", () => {
      cardStore.save(
        makeRecord({ requestId: "req-001", documentType: "11111111" }),
      );
      cardStore.save(
        makeRecord({ requestId: "req-002", documentType: "22222222" }),
      );
      expect(cardStore.findAll()).toHaveLength(2);
    });
  });
});
