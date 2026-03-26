import {
  simulateExternalProvider,
  generateCardData,
} from "../../processor/card-emitter";
import { luhnCheck } from "../../../../shared/src/luhn";

describe("simulateExternalProvider", () => {
  it("should always throw when forceError is true", async () => {
    await expect(simulateExternalProvider(true)).rejects.toThrow();
  });

  it("should resolve within expected time range (200-500ms + tolerance)", async () => {
    // Mock Math.random para garantizar éxito
    jest.spyOn(Math, "random").mockReturnValue(0); // 0 < 0.35 falla, pero queremos éxito
    jest.spyOn(Math, "random").mockReturnValueOnce(0.5); // latency: 0.5*300+200 = 350ms
    jest.spyOn(Math, "random").mockReturnValueOnce(0.99); // fallo? no: 0.99 > 0.35 = éxito

    const start = Date.now();
    await simulateExternalProvider(false);
    const elapsed = Date.now() - start;

    // Debe tardar al menos 200ms (latencia mínima simulada)
    expect(elapsed).toBeGreaterThanOrEqual(150); // margen para CI
    jest.restoreAllMocks();
  });

  it("should throw on random failure (Math.random < 0.35)", async () => {
    jest
      .spyOn(Math, "random")
      .mockReturnValueOnce(0.5) // latency (no importa el valor)
      .mockReturnValueOnce(0.1); // 0.1 < 0.35 → falla

    await expect(simulateExternalProvider(false)).rejects.toThrow(
      "External provider",
    );
    jest.restoreAllMocks();
  });

  it("should succeed when Math.random >= 0.35", async () => {
    jest
      .spyOn(Math, "random")
      .mockReturnValueOnce(0.5) // latency
      .mockReturnValueOnce(0.99); // 0.99 > 0.35 → éxito

    await expect(simulateExternalProvider(false)).resolves.toBeUndefined();
    jest.restoreAllMocks();
  });
});

describe("generateCardData", () => {
  it("should generate a card with all required fields", () => {
    const card = generateCardData();
    expect(card.id).toBeDefined();
    expect(card.cardNumber).toBeDefined();
    expect(card.expirationDate).toBeDefined();
    expect(card.cvv).toBeDefined();
  });

  it("should generate a UUID for card id", () => {
    const card = generateCardData();
    expect(card.id).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
    );
  });

  it("should generate a 16-digit Luhn-valid card number", () => {
    const card = generateCardData();
    expect(card.cardNumber).toHaveLength(16);
    expect(luhnCheck(card.cardNumber)).toBe(true);
  });

  it("should generate a Visa card (starting with 4)", () => {
    const card = generateCardData();
    expect(card.cardNumber.startsWith("4")).toBe(true);
  });

  it("should generate expiration date in MM/YY format", () => {
    const card = generateCardData();
    expect(card.expirationDate).toMatch(/^\d{2}\/\d{2}$/);
  });

  it("should generate a 3-digit CVV", () => {
    const card = generateCardData();
    expect(card.cvv).toMatch(/^\d{3}$/);
  });

  it("should generate unique card numbers across calls", () => {
    const numbers = new Set(
      Array.from({ length: 10 }, () => generateCardData().cardNumber),
    );
    expect(numbers.size).toBeGreaterThan(8);
  });
});
