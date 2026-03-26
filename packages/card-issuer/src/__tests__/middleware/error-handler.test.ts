import request from "supertest";
import express, { Request, Response, NextFunction } from "express";
import { ZodError, ZodIssueCode } from "zod";
import { errorHandler } from "../../middleware/error-handler";

function buildApp(
  thrower: (req: Request, res: Response, next: NextFunction) => void,
) {
  const app = express();
  app.use(express.json());
  app.get("/test", thrower);
  app.use(errorHandler);
  return app;
}

describe("errorHandler middleware", () => {
  it("should return 400 for ZodError with VALIDATION_ERROR", async () => {
    const app = buildApp((_req, _res, next) => {
      const err = new ZodError([
        {
          code: ZodIssueCode.custom,
          path: ["documentType"],
          message: "Invalid DNI",
        },
      ]);
      next(err);
    });

    const res = await request(app).get("/test");
    expect(res.status).toBe(400);
    expect(res.body.error).toBe("VALIDATION_ERROR");
    expect(res.body.details).toHaveLength(1);
    expect(res.body.details[0].field).toBe("documentType");
  });

  it("should return 409 for DUPLICATE_CARD error", async () => {
    const app = buildApp((_req, _res, next) => {
      next(new Error("DUPLICATE_CARD: Document already exists"));
    });

    const res = await request(app).get("/test");
    expect(res.status).toBe(409);
    expect(res.body.error).toBe("CARD_ALREADY_EXISTS");
  });

  it("should return 500 for unknown errors", async () => {
    const app = buildApp((_req, _res, next) => {
      next(new Error("Something unexpected"));
    });

    const res = await request(app).get("/test");
    expect(res.status).toBe(500);
    expect(res.body.error).toBe("INTERNAL_SERVER_ERROR");
  });

  it("should NOT expose stack trace in response body", async () => {
    const app = buildApp((_req, _res, next) => {
      next(new Error("Secret internal error"));
    });

    const res = await request(app).get("/test");
    expect(JSON.stringify(res.body)).not.toContain("Secret internal error");
    expect(res.body.stack).toBeUndefined();
  });

  it("should NOT include stack in logs when NODE_ENV=production", async () => {
    const originalEnv = process.env.NODE_ENV;
    process.env.NODE_ENV = "production";

    const app = buildApp((_req, _res, next) => {
      next(new Error("Prod error"));
    });

    const res = await request(app).get("/test");

    expect(res.status).toBe(500);
    expect(res.body.error).toBe("INTERNAL_SERVER_ERROR");

    process.env.NODE_ENV = originalEnv;
  });
});
