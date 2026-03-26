/**
 * Middleware de logging de requests HTTP.
 * Loggea cada request con su duración para detectar endpoints lentos.
 * En producción esto alimenta dashboards de latencia.
 */

import { Request, Response, NextFunction } from "express";
import { createLogger, metrics } from "@io/shared";

const logger = createLogger("card-issuer:http");

export function requestLogger(
  req: Request,
  res: Response,
  next: NextFunction,
): void {
  const startMs = Date.now();

  res.on("finish", () => {
    const durationMs = Date.now() - startMs;
    const level =
      res.statusCode >= 500 ? "error" : res.statusCode >= 400 ? "warn" : "info";

    logger[level](
      {
        method: req.method,
        path: req.path,
        statusCode: res.statusCode,
        durationMs,
        userAgent: req.headers["user-agent"],
        // IP para auditoría — en producción usar X-Forwarded-For
        ip: req.ip,
      },
      `${req.method} ${req.path} ${res.statusCode} ${durationMs}ms`,
    );

    metrics.timing(`http.${req.method.toLowerCase()}.${req.path}`, durationMs);
    metrics.increment(`http.status.${res.statusCode}`);
  });

  next();
}
