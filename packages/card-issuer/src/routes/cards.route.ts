/**
 * Rutas del card-issuer.
 *
 * POST /cards/issue  — Solicitar emisión de tarjeta
 * GET  /cards        — Listar todas las solicitudes (admin/debug)
 * GET  /cards/:requestId — Consultar estado de una solicitud
 */

import { Router, Request, Response, NextFunction } from "express";
import { v4 as uuidv4 } from "uuid";
import { CardIssueSchema } from "../validators/card-issue.validator";
import { cardStore } from "../db/card-store";
import { publishEvent } from "../kafka/producer";
import { createLogger, metrics, TOPICS, CardEvent } from "@io/shared";

const router = Router();
const logger = createLogger("card-issuer:cards-route");

// Contador global de eventos — para el campo `id` de CloudEvents
let eventIdCounter = 0;

// ─── POST /cards/issue ────────────────────────────────────────────────────────
router.post(
  "/issue",
  async (req: Request, res: Response, next: NextFunction) => {
    const startMs = Date.now();

    try {
      // 1. Validar payload con Zod (lanza ZodError si falla -> errorHandler)

      const input = CardIssueSchema.parse(req.body);
      const { customer, product, forceError } = input;

      // 2. REGLA DE NEGOCIO CRÍTICA: verificar unicidad de tarjeta
      //    Esta es la primera capa de protección. La segunda está en cardStore.save().
      //    Verificamos ANTES de generar el requestId para no desperdiciar recursos.
      const existing = cardStore.findByDocument(
        customer.documentType,
        customer.documentNumber,
      );
      if (existing) {
        logger.warn(
          {
            documentType: customer.documentType,
            documentNumber: customer.documentNumber,
            existingRequestId: existing.requestId,
            existingStatus: existing.status,
          },
          "Duplicate card request rejected",
        );

        metrics.increment("card.requests.duplicate");
        res.status(409).json({
          error: "CARD_ALREADY_EXISTS",
          message: "This customer already has a card issued or in process",
          existingRequestId: existing.requestId,
          currentStatus: existing.status,
        });
        return;
      }

      // 3. Generar requestId — este será el `source` en CloudEvents
      //    Une TODOS los eventos del mismo flujo (requested -> issued/failed -> dlq)
      const requestId = uuidv4();
      const now = new Date().toISOString();

      // 4. Persistir ANTES de publicar a Kafka
      //    Si Kafka falla después de guardar, podemos recuperarnos.
      //    Si guardamos después de Kafka, tendríamos un evento huérfano imposible de rastrear.
      cardStore.save({
        requestId,
        documentType: customer.documentType,
        documentNumber: customer.documentNumber,
        email: customer.email,
        age: customer.age,
        type: product.type,
        currency: product.currency,
        status: "PENDING",
        createdAt: now,
        updatedAt: now,
        attempts: 0,
      });

      // 5. Construir evento CloudEvents
      const event: CardEvent = {
        id: ++eventIdCounter,
        specversion: "1.0",
        source: requestId,
        type: TOPICS.CARD_REQUESTED,
        time: now,
        datacontenttype: "application/json",
        data: {
          customer: {
            documentType: customer.documentType,
            documentNumber: customer.documentNumber,
            fullName: customer.fullName,
            email: customer.email,
            age: customer.age,
          },
          product: {
            type: product.type,
            currency: product.currency,
          },
          forceError: forceError,
          requestId,
          status: "PENDING",
        },
      };

      // 6. Publicar a Kafka
      await publishEvent(TOPICS.CARD_REQUESTED, event);

      // 7. Métricas y logs
      const durationMs = Date.now() - startMs;
      metrics.increment("card.requests.total");
      metrics.timing("card.requests.duration", durationMs);

      logger.info(
        {
          requestId,
          documentType: customer.documentType,
          documentNumber: customer.documentNumber,
          email: customer.email,
          eventId: event.id,
          durationMs,
        },
        "Card issue request accepted and published",
      );

      // 8. Responder al cliente
      res.status(202).json({
        requestId,
        status: "PENDING",
        message: "Card issue request received. Processing asynchronously.",
      });
    } catch (err) {
      metrics.increment("card.requests.error");
      next(err);
    }
  },
);

// ─── GET /cards/:requestId ────────────────────────────────────────────────────
router.get("/:requestId", (req: Request, res: Response) => {
  const { requestId } = req.params;
  const record = cardStore.findByRequestId(requestId);

  if (!record) {
    res.status(404).json({ error: "NOT_FOUND", message: "Request not found" });
    return;
  }

  // Nunca exponer el CVV — la sanitización del logger aplica aquí también
  const response: Record<string, unknown> = {
    requestId: record.requestId,
    status: record.status,
    type: record.type,
    currency: record.currency,
    createdAt: record.createdAt,
    updatedAt: record.updatedAt,
    attempts: record.attempts,
  };

  if (record.card) {
    response.card = {
      id: record.card.id,
      cardNumber: `****-****-****-${record.card.cardNumber.slice(-4)}`, // enmascarado
      expirationDate: record.card.expirationDate,
      // CVV nunca se expone en consultas — PCI DSS
    };
  }

  if (record.errorMessage) {
    response.errorMessage = record.errorMessage;
  }

  res.json(response);
});

// ─── GET /cards ───────────────────────────────────────────────────────────────
router.get("/", (_req: Request, res: Response) => {
  const records = cardStore.findAll().map((r) => ({
    requestId: r.requestId,
    documentType: r.documentType,
    documentNumber: r.documentNumber,
    status: r.status,
    createdAt: r.createdAt,
    updatedAt: r.updatedAt,
    attempts: r.attempts,
  }));
  res.json({ total: records.length, records });
});

export default router;
