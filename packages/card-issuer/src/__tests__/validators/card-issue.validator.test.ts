/**
 * Tests del validator Zod — cada regla de negocio del enunciado tiene su test.
 *
 * Reglas validadas:
 * - documentType: exactamente 8 dígitos numéricos (DNI peruano)
 * - email: formato RFC válido
 * - age: entero >= 18
 * - type: literal 'VISA'
 * - currency: enum 'PEN' | 'USD'
 * - forceError: booleano opcional, default false
 */
import { CardIssueSchema } from "../../validators/card-issue.validator";
import { ZodError } from "zod";

const VALID_PAYLOAD = {
  customer: {
    fullName: "joven cliente5",
    documentType: "DNI",
    documentNumber: "12345676",
    email: "joven.1@example.com",
    age: 29,
  },
  product: {
    type: "VISA",
    currency: "PEN",
  },
  forceError: false,
};

describe("CardIssueSchema", () => {
  describe("valid payloads", () => {
    it("should accept a fully valid payload", () => {
      expect(() => CardIssueSchema.parse(VALID_PAYLOAD)).not.toThrow();
    });

    it("should accept currency USD", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, currency: "USD" },
        }),
      ).not.toThrow();
    });

    it("should accept age exactly 18 (minimum)", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, age: 18 },
        }),
      ).not.toThrow();
    });

    it("should accept forceError: true", () => {
      const result = CardIssueSchema.parse({
        ...VALID_PAYLOAD,
        forceError: true,
      });
      expect(result.forceError).toBe(true);
    });

    it("should default forceError to false when omitted", () => {
      const result = CardIssueSchema.parse(VALID_PAYLOAD);
      expect(result.forceError).toBe(false);
    });
  });

  describe("documentNumber validation", () => {
    it("should reject DNI with letters", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentNumber: "1234ABCD" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject DNI with 7 digits (too short)", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentNumber: "1234567" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject DNI with 9 digits (too long)", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentNumber: "123456789" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject empty string", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentNumber: "" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject DNI with special characters", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentNumber: "1234-678" },
        }),
      ).toThrow(ZodError);
    });

    it("should include field name in error path", () => {
      let caught: unknown;
      try {
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, documentType: "ABC" },
        });
      } catch (e) {
        caught = e;
      }
      expect(caught).toBeDefined();
      const err = caught as ZodError;
      expect(err.errors[0].path).toContain("documentType");
    });
  });

  describe("email validation", () => {
    it("should reject email without @", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, email: "userexample.com" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject email without domain", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, email: "user@" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject empty email", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, email: "" },
        }),
      ).toThrow(ZodError);
    });
  });

  describe("age validation", () => {
    it("should reject age 17 (under minimum)", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: {
            ...VALID_PAYLOAD.customer,
            age: 17,
          },
        }),
      ).toThrow(ZodError);
    });

    it("should reject negative age", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: {
            ...VALID_PAYLOAD.customer,
            age: -1,
          },
        }),
      ).toThrow(ZodError);
    });

    it("should reject decimal age", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, age: 25.5 },
        }),
      ).toThrow(ZodError);
    });

    it("should reject age over 120", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          customer: { ...VALID_PAYLOAD.customer, age: 121 },
        }),
      ).toThrow(ZodError);
    });
  });

  describe("type validation", () => {
    it("should reject MASTERCARD", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, type: "MASTERCARD" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject AMEX", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, type: "AMEX" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject lowercase visa", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, type: "visa" },
        }),
      ).toThrow(ZodError);
    });
  });

  describe("currency validation", () => {
    it("should reject EUR", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, currency: "EUR" },
        }),
      ).toThrow(ZodError);
    });

    it("should reject USD lowercase", () => {
      expect(() =>
        CardIssueSchema.parse({
          ...VALID_PAYLOAD,
          product: { ...VALID_PAYLOAD.product, currency: "usd" },
        }),
      ).toThrow(ZodError);
    });
  });

  describe("multiple errors", () => {
    it("should report all field errors at once", () => {
      let caught: unknown;
      try {
        CardIssueSchema.parse({
          customer: {
            documentType: "ABC",
            email: "no-email",
            age: 15,
          },
          product: {
            type: "AMEX",
            currency: "EUR",
          },
        });
      } catch (e) {
        caught = e;
      }
      expect(caught).toBeDefined();
      const err = caught as ZodError;
      const fields = err.errors.map((e) => e.path.join("."));
      expect(fields).toContain("customer.documentType");
      expect(fields).toContain("customer.email");
      expect(fields).toContain("customer.age");
      expect(fields).toContain("product.type");
      expect(fields).toContain("product.currency");
    });
  });
});
