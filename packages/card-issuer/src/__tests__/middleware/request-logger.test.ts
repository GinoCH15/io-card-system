import request from "supertest";
import express from "express";

jest.mock("@io/shared", () => {
  const mockInfo = jest.fn();
  const mockWarn = jest.fn();
  const mockError = jest.fn();

  const mockTiming = jest.fn();
  const mockIncrement = jest.fn();

  return {
    createLogger: () => ({
      info: mockInfo,
      warn: mockWarn,
      error: mockError,
    }),
    metrics: {
      timing: mockTiming,
      increment: mockIncrement,
    },
    __mocks: {
      mockInfo,
      mockWarn,
      mockError,
      mockTiming,
      mockIncrement,
    },
  };
});

import { requestLogger } from "../../middleware/request-logger";
import * as shared from "@io/shared";

const { __mocks, metrics } = shared as any;

function buildApp(status = 200) {
  const app = express();

  app.use(requestLogger);

  app.get("/test", (_req, res) => {
    res.status(status).json({ ok: true });
  });

  return app;
}

describe("requestLogger middleware", () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  it("should log info for 2xx responses", async () => {
    const app = buildApp(200);

    await request(app).get("/test");

    expect(__mocks.mockInfo).toHaveBeenCalled();
  });

  it("should log warn for 4xx responses", async () => {
    const app = buildApp(404);

    await request(app).get("/test");

    expect(__mocks.mockWarn).toHaveBeenCalled();
  });

  it("should log error for 5xx responses", async () => {
    const app = buildApp(500);

    await request(app).get("/test");

    expect(__mocks.mockError).toHaveBeenCalled();
  });

  it("should record metrics", async () => {
    const app = buildApp(200);

    await request(app).get("/test");

    expect(metrics.timing).toHaveBeenCalledWith(
      expect.stringContaining("http.get./test"),
      expect.any(Number),
    );

    expect(metrics.increment).toHaveBeenCalledWith("http.status.200");
  });
});
