/**
 * Motor de reintentos con backoff exponencial.
 *
 * Decisiones de diseño:
 *
 * 1. Backoff exponencial (1s → 2s → 4s) según el enunciado.
 *    ¿Por qué exponencial y no fijo?
 *    Si el proveedor externo está saturado, atacarlo cada 1s empeora la situación.
 *    El backoff da tiempo al proveedor para recuperarse ("circuit breaker suave").
 *
 * 2. Máximo 3 reintentos (4 intentos totales: 1 inicial + 3 reintentos).
 *    Importante: el enunciado dice "máximo 3 reintentos", no "máximo 3 intentos".
 *
 * 3. Cada intento se loggea con su número y la razón del fallo anterior.
 *    En producción, estos logs son la primera herramienta para diagnosticar
 *    problemas con el proveedor externo.
 *
 * 4. Si se agotan los reintentos → DLQ (Dead Letter Queue).
 *    El mensaje en el DLQ incluye el payload original, los intentos y el error.
 *    Esto permite al equipo de operaciones hacer replay manual cuando el
 *    proveedor externo se recupere.
 */

import { CardEvent, TOPICS, createLogger, metrics } from "@io/shared";
import { simulateExternalProvider, generateCardData } from "./card-emitter";
import { processorCardStore } from "../db/card-store";
import { publishEvent } from "../kafka/producer";

const logger = createLogger("card-processor:retry");

// Delays en ms según el enunciado: 1s, 2s, 4s
const RETRY_DELAYS_MS = [1_000, 2_000, 4_000] as const;
const MAX_RETRIES = 3;

// Contador de eventos — para el campo id del CloudEvent
let eventCounter = 0;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Procesa un evento de solicitud de tarjeta con reintentos automáticos.
 * Publica el resultado en io.cards.issued.v1 (éxito) o en el DLQ (fallo).
 */
export async function processWithRetry(event: CardEvent): Promise<void> {
  const requestId = event.source;
  let lastError: Error = new Error("Unknown error");

  // Registrar en el store local del processor
  processorCardStore.upsert({
    requestId,
    documentType: event.data.customer.documentType,
    documentNumber: event.data.customer.documentNumber,
    status: "PENDING",
    attempts: 0,
    updatedAt: new Date().toISOString(),
  });

  // Intentos: 0 = intento inicial, 1-3 = reintentos
  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    const isRetry = attempt > 0;

    logger.info(
      {
        requestId,
        attempt,
        isRetry,
        forceError: event.data.forceError,
      },
      isRetry
        ? `Retry attempt ${attempt}/${MAX_RETRIES}`
        : "Processing card issue request",
    );

    metrics.increment("card.processing.attempts");

    try {
      // Llamada al "proveedor externo" (simulado)
      const startMs = Date.now();
      await simulateExternalProvider(event.data.forceError);
      const durationMs = Date.now() - startMs;

      // ─── ÉXITO ───────────────────────────────────────────────────────────
      const cardData = generateCardData();
      // Actualizar store del processor
      processorCardStore.upsert({
        requestId,
        documentType: event.data.customer.documentType,
        documentNumber: event.data.customer.documentNumber,
        status: "ISSUED",
        attempts: attempt + 1,
        card: cardData,
        processedAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      });

      // Publicar evento de éxito
      const issuedEvent: CardEvent = {
        id: ++eventCounter,
        specversion: "1.0",
        source: requestId,
        type: TOPICS.CARD_ISSUED,
        time: new Date().toISOString(),
        datacontenttype: "application/json",
        data: {
          ...event.data,
          status: "ISSUED",
          card: cardData,
          attempts: attempt + 1, // incluir para que el issuer actualice el store
        },
      };

      await publishEvent(TOPICS.CARD_ISSUED, issuedEvent);

      metrics.increment("card.processing.success");
      metrics.timing("card.processing.duration", durationMs);

      // Loggear con número enmascarado — PCI DSS
      logger.info(
        {
          requestId,
          attempt: attempt + 1,
          cardId: cardData.id,
          cardNumber: cardData.cardNumber, // el logger sanitiza automáticamente
          durationMs,
        },
        "Card issued successfully",
      );

      return; // Salir del loop — éxito
    } catch (err) {
      lastError = err instanceof Error ? err : new Error(String(err));

      logger.warn(
        {
          requestId,
          attempt,
          error: lastError.message,
          nextRetryIn: attempt < MAX_RETRIES ? RETRY_DELAYS_MS[attempt] : null,
          willRetry: attempt < MAX_RETRIES,
        },
        `Processing attempt ${attempt + 1} failed`,
      );

      metrics.increment(`card.processing.failure.attempt.${attempt + 1}`);

      // Si quedan reintentos, esperar antes del siguiente
      if (attempt < MAX_RETRIES) {
        await sleep(RETRY_DELAYS_MS[attempt]);
      }
    }
  }

  // ─── AGOTADOS LOS REINTENTOS → DLQ ───────────────────────────────────────
  await sendToDLQ(event, lastError, MAX_RETRIES + 1);
}

/**
 * Envía el evento fallido al Dead Letter Queue con contexto completo.
 *
 * El DLQ incluye:
 * - El payload original (para poder hacer replay)
 * - El número de intentos realizados
 * - El error final
 * - El tópico original (para saber desde dónde vino)
 *
 * Esto es lo que permite al equipo de operaciones diagnosticar
 * y resolver el problema sin perder la solicitud del cliente.
 */
async function sendToDLQ(
  event: CardEvent,
  error: Error,
  totalAttempts: number,
): Promise<void> {
  const requestId = event.source;
  const now = new Date().toISOString();

  // Actualizar estado en el store
  processorCardStore.upsert({
    requestId,
    documentType: event.data.customer.documentType,
    documentNumber: event.data.customer.documentNumber,
    status: "FAILED",
    attempts: totalAttempts,
    errorMessage: error.message,
    updatedAt: now,
  });

  const dlqEvent: CardEvent = {
    id: ++eventCounter,
    specversion: "1.0",
    source: requestId,
    type: TOPICS.CARD_DLQ,
    time: now,
    datacontenttype: "application/json",
    data: {
      ...event.data,
      status: "FAILED",
      error: {
        message: error.message,
        attempts: totalAttempts,
        failedAt: now,
        originalTopic: TOPICS.CARD_REQUESTED,
        // Stack solo en no-producción — no exponer internos en producción
        stack: process.env.NODE_ENV !== "production" ? error.stack : undefined,
      },
    },
  };

  await publishEvent(TOPICS.CARD_DLQ, dlqEvent);

  metrics.increment("card.processing.dlq");

  logger.error(
    {
      requestId,
      totalAttempts,
      error: error.message,
      topic: TOPICS.CARD_DLQ,
    },
    "Card processing failed after max retries — sent to DLQ",
  );
}
