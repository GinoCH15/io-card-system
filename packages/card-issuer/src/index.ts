/**
 * Entry point del card-issuer.
 *
 * Orden de arranque:
 * 1. Crear servidor Express
 * 2. Registrar middlewares (orden importa)
 * 3. Registrar rutas
 * 4. Conectar productor Kafka
 * 5. Iniciar servidor HTTP
 * 6. Registrar señales de apagado graceful
 */

import express from "express";
import { createLogger, metrics, ensureTopicsExist } from "@io/shared";
import { requestLogger } from "./middleware/request-logger";
import { errorHandler } from "./middleware/error-handler";
import cardsRouter from "./routes/cards.route";
import { getProducer, disconnectProducer } from "./kafka/producer";
import {
  startResultConsumer,
  disconnectResultConsumer,
} from "./kafka/consumer";

const logger = createLogger("card-issuer");
const PORT = parseInt(process.env.PORT ?? "3001", 10);

async function bootstrap(): Promise<void> {
  const app = express();

  // ── Middlewares ────────────────────────────────────────────────────────────
  app.use(express.json());
  app.use(requestLogger);

  // ── Rutas ──────────────────────────────────────────────────────────────────
  app.use("/cards", cardsRouter);

  // Endpoint de health check — para Docker/K8s y para que Kafka UI pueda verificar
  app.get("/health", (_req, res) => {
    res.json({
      status: "ok",
      service: "card-issuer",
      uptime: process.uptime(),
      ts: new Date().toISOString(),
    });
  });

  // Endpoint de métricas — observabilidad sin Prometheus
  app.get("/metrics", (_req, res) => {
    res.json(metrics.snapshot());
  });

  // Error handler SIEMPRE al final
  app.use(errorHandler);

  // ── Inicializar tópicos Kafka antes de aceptar tráfico ───────────────────
  // Resuelve la race condition de KRaft: el broker puede reportar "healthy"
  // antes de que los metadatos de particiones estén listos.
  // ensureTopicsExist espera hasta que los tópicos tengan líderes asignados.
  const kafkaBroker = process.env.KAFKA_BROKER ?? "localhost:9092";
  logger.info({ broker: kafkaBroker }, "Initializing Kafka topics...");
  await ensureTopicsExist(kafkaBroker);

  // ── Conectar productor (después de confirmar que los tópicos existen) ────
  logger.info({}, "Connecting Kafka producer...");
  await getProducer();

  // ── Iniciar consumer de resultados ────────────────────────────────────────
  // Escucha io.cards.issued.v1 y io.card.requested.v1.dlq para actualizar
  // el store local con el resultado que publica el card-processor.
  // Sin esto, todas las solicitudes quedan eternamente en PENDING.
  logger.info({}, "Starting result consumer...");
  await startResultConsumer();

  // ── Iniciar servidor HTTP ─────────────────────────────────────────────────
  const server = app.listen(PORT, () => {
    logger.info({ port: PORT }, "card-issuer started");
  });

  // ── Graceful shutdown ─────────────────────────────────────────────────────
  // En producción financiera, un shutdown abrupto puede dejar mensajes
  // a medio publicar. El graceful shutdown cierra limpiamente.
  async function shutdown(signal: string): Promise<void> {
    logger.info({ signal }, "Shutdown signal received, closing gracefully...");
    server.close(async () => {
      await disconnectResultConsumer();
      await disconnectProducer();
      logger.info({}, "card-issuer stopped");
      process.exit(0);
    });
  }

  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));
}

bootstrap().catch((err) => {
  console.error("Fatal error during bootstrap:", err);
  process.exit(1);
});
