/**
 * Entry point del card-processor.
 *
 * Este servicio es un consumer puro — no expone HTTP al exterior
 * salvo un pequeño servidor de health check y métricas
 * para que Docker/K8s pueda verificar que está vivo.
 */

import http from "http";
import { createLogger, metrics, ensureTopicsExist } from "@io/shared";
import { startConsumer, disconnectConsumer } from "./kafka/consumer";
import { getProducer, disconnectProducer } from "./kafka/producer";

const logger = createLogger("card-processor");
const HEALTH_PORT = parseInt(process.env.HEALTH_PORT ?? "3002", 10);

async function bootstrap(): Promise<void> {
  logger.info({}, "card-processor starting...");

  // ── Servidor HTTP mínimo (health + métricas) ───────────────────────────────
  const server = http.createServer((req, res) => {
    if (req.url === "/health") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          status: "ok",
          service: "card-processor",
          uptime: process.uptime(),
          ts: new Date().toISOString(),
        }),
      );
    } else if (req.url === "/metrics") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(metrics.snapshot()));
    } else {
      res.writeHead(404);
      res.end();
    }
  });

  server.listen(HEALTH_PORT, () => {
    logger.info({ port: HEALTH_PORT }, "Health/metrics server started");
  });

  // ── Inicializar tópicos Kafka antes de conectar el consumer ──────────────
  const kafkaBroker = process.env.KAFKA_BROKER ?? "localhost:9092";
  logger.info({ broker: kafkaBroker }, "Initializing Kafka topics...");
  await ensureTopicsExist(kafkaBroker);

  // ── Conectar productor primero, luego el consumer ─────────────────────────
  // El productor debe estar listo antes de que el consumer empiece a procesar,
  // ya que retry-handler lo usa para publicar ISSUED y DLQ.
  logger.info({}, "Connecting Kafka producer...");
  await getProducer();

  logger.info({}, "Starting Kafka consumer...");
  await startConsumer();
  logger.info({}, "card-processor ready");

  // ── Graceful shutdown ──────────────────────────────────────────────────────
  async function shutdown(signal: string): Promise<void> {
    logger.info({ signal }, "Shutdown signal received");
    server.close(async () => {
      await disconnectConsumer();
      await disconnectProducer();
      logger.info({}, "card-processor stopped cleanly");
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
