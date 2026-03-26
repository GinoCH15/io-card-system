/**
 * Middleware global de manejo de errores.
 *
 * ¿Por qué centralizar el manejo de errores?
 * En banca, TODOS los errores deben ser loggeados con contexto
 * y devueltos en un formato estandarizado. Un stack trace expuesto
 * al cliente es un riesgo de seguridad (information disclosure).
 */

import { Request, Response, NextFunction } from "express";
import { ZodError } from "zod";
import { createLogger } from "@io/shared";

const logger = createLogger("card-issuer:error-handler");

export interface ApiError {
  error: string;
  message: string;
  details?: unknown;
  requestId?: string;
}

export function errorHandler(
  err: Error,
  req: Request,
  res: Response,
  _next: NextFunction,
): void {
  // Error de validación Zod — 400
  if (err instanceof ZodError) {
    const details = err.errors.map((e) => ({
      field: e.path.join("."),
      message: e.message,
    }));

    logger.warn(
      {
        path: req.path,
        method: req.method,
        details,
      },
      "Validation error",
    );

    res.status(400).json({
      error: "VALIDATION_ERROR",
      message: "Request validation failed",
      details,
    } satisfies ApiError);
    return;
  }

  // Error de tarjeta duplicada — 409 Conflict
  if (err.message.startsWith("DUPLICATE_CARD")) {
    logger.warn(
      {
        path: req.path,
        method: req.method,
        error: err.message,
      },
      "Duplicate card attempt",
    );

    res.status(409).json({
      error: "CARD_ALREADY_EXISTS",
      message: "This customer already has a card issued or in process",
    } satisfies ApiError);
    return;
  }

  // Error no esperado — 500
  // IMPORTANTE: nunca exponer el stack trace al cliente
  logger.error(
    {
      path: req.path,
      method: req.method,
      error: err.message,
      // stack solo en logs internos, nunca al cliente
      stack: process.env.NODE_ENV !== "production" ? err.stack : undefined,
    },
    "Unhandled error",
  );

  res.status(500).json({
    error: "INTERNAL_SERVER_ERROR",
    message: "An unexpected error occurred. Please try again later.",
  } satisfies ApiError);
}
