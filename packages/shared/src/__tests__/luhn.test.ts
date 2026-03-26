import {
  luhnCheck,
  generateLuhnCardNumber,
  generateCVV,
  getExpirationDate,
} from "../luhn";

describe("luhnCheck", () => {
  it("should return true for a known valid Visa card number", () => {
    // 4532015112830366 es un número Visa con Luhn válido conocido
    expect(luhnCheck("4532015112830366")).toBe(true);
  });

  it("should return true for another known valid number", () => {
    expect(luhnCheck("4111111111111111")).toBe(true);
  });

  it("should return false when a digit is altered", () => {
    // Cambiar el último dígito rompe el checksum
    expect(luhnCheck("4532015112830367")).toBe(false);
  });

  it("should return false for a random invalid number", () => {
    expect(luhnCheck("1234567890123456")).toBe(false);
  });

  it("should ignore non-numeric characters before checking", () => {
    // Con guiones — mismo número que el primero
    expect(luhnCheck("4532-0151-1283-0366")).toBe(true);
  });
});

describe("generateLuhnCardNumber", () => {
  it("should generate a 16-digit number", () => {
    const card = generateLuhnCardNumber();
    expect(card).toHaveLength(16);
  });

  it("should start with 4 (Visa prefix)", () => {
    const card = generateLuhnCardNumber();
    expect(card.startsWith("4")).toBe(true);
  });

  it("should pass Luhn validation", () => {
    const card = generateLuhnCardNumber();
    expect(luhnCheck(card)).toBe(true);
  });

  it("should generate different numbers on each call", () => {
    const cards = new Set(Array.from({ length: 20 }, generateLuhnCardNumber));
    // Con 20 llamadas, prácticamente imposible que salgan duplicados
    expect(cards.size).toBeGreaterThan(15);
  });
});

describe("generateCVV", () => {
  it("should return exactly 3 digits", () => {
    const cvv = generateCVV();
    expect(cvv).toMatch(/^\d{3}$/);
  });

  it("should be between 100 and 999", () => {
    const cvv = parseInt(generateCVV(), 10);
    expect(cvv).toBeGreaterThanOrEqual(100);
    expect(cvv).toBeLessThanOrEqual(999);
  });

  it("should generate different CVVs across calls", () => {
    const cvvs = new Set(Array.from({ length: 50 }, generateCVV));
    expect(cvvs.size).toBeGreaterThan(10);
  });
});

describe("getExpirationDate", () => {
  it("should return a string in MM/YY format", () => {
    const date = getExpirationDate(3);
    expect(date).toMatch(/^\d{2}\/\d{2}$/);
  });

  it("should return a date N years in the future", () => {
    const now = new Date();
    const date = getExpirationDate(3);
    const [mm, yy] = date.split("/");
    const expYear = 2000 + parseInt(yy, 10);
    const expMonth = parseInt(mm, 10);

    expect(expYear).toBe(now.getFullYear() + 3);
    // El mes puede ser el actual o uno más si hay overflow, pero debe ser válido
    expect(expMonth).toBeGreaterThanOrEqual(1);
    expect(expMonth).toBeLessThanOrEqual(12);
  });

  it("should pad month with leading zero", () => {
    jest.useFakeTimers().setSystemTime(new Date("2024-01-15"));

    const date = getExpirationDate(1);

    expect(date.startsWith("01/")).toBe(true);

    jest.useRealTimers();
  });
});
