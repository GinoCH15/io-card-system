import { createLogger } from "../logger";

describe("createLogger", () => {
  let stdoutSpy: jest.SpyInstance;
  let stderrSpy: jest.SpyInstance;

  beforeEach(() => {
    stdoutSpy = jest
      .spyOn(process.stdout, "write")
      .mockImplementation(() => true);
    stderrSpy = jest
      .spyOn(process.stderr, "write")
      .mockImplementation(() => true);
  });

  afterEach(() => {
    stdoutSpy.mockRestore();
    stderrSpy.mockRestore();
  });

  it("should write JSON to stdout for info level", () => {
    const logger = createLogger("test-service");
    logger.info({ requestId: "abc" }, "Test message");

    expect(stdoutSpy).toHaveBeenCalledTimes(1);
    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.level).toBe("info");
    expect(output.service).toBe("test-service");
    expect(output.message).toBe("Test message");
    expect(output.requestId).toBe("abc");
    expect(output.timestamp).toBeDefined();
  });

  it("should write to stderr for error level", () => {
    const logger = createLogger("test-service");
    logger.error({ code: 500 }, "Something failed");

    expect(stderrSpy).toHaveBeenCalledTimes(1);
    const output = JSON.parse(stderrSpy.mock.calls[0][0] as string);
    expect(output.level).toBe("error");
  });

  it("should write to stderr for fatal level", () => {
    const logger = createLogger("test-service");
    logger.fatal({}, "Fatal crash");

    expect(stderrSpy).toHaveBeenCalledTimes(1);
    const output = JSON.parse(stderrSpy.mock.calls[0][0] as string);
    expect(output.level).toBe("fatal");
  });

  it("should redact cvv field — PCI DSS compliance", () => {
    const logger = createLogger("test-service");
    logger.info({ cvv: "123" }, "Card data");

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.cvv).toBe("[REDACTED]");
  });

  it("should redact password field", () => {
    const logger = createLogger("test-service");
    logger.info({ password: "supersecret" }, "Auth event");

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.password).toBe("[REDACTED]");
  });

  it("should mask cardNumber showing only last 4 digits", () => {
    const logger = createLogger("test-service");
    logger.info({ cardNumber: "4532015112830366" }, "Card event");

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.cardNumber).toBe("****-****-****-0366");
    expect(output.cardNumber).not.toContain("4532");
  });

  it("should not redact non-sensitive fields", () => {
    const logger = createLogger("test-service");
    logger.info(
      { requestId: "abc-123", email: "test@example.com" },
      "Normal log",
    );

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.requestId).toBe("abc-123");
    expect(output.email).toBe("test@example.com");
  });

  it("should include ISO timestamp in every log entry", () => {
    const logger = createLogger("test-service");
    logger.warn({}, "Warning");

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);
    expect(output.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/);
  });

  it("should write JSON to stdout for debug level", () => {
    const logger = createLogger("test-service");

    logger.debug({ requestId: "debug-123" }, "Debug message");

    expect(stdoutSpy).toHaveBeenCalledTimes(1);

    const output = JSON.parse(stdoutSpy.mock.calls[0][0] as string);

    expect(output.level).toBe("debug");
    expect(output.service).toBe("test-service");
    expect(output.message).toBe("Debug message");
    expect(output.requestId).toBe("debug-123");
  });
});
