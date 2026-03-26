/**
 * Consumer Kafka del card-processor.
 * Decisiones:
 * - autoCommit: false → no perder mensajes ante reinicios
 * - heartbeat() explícito → el procesamiento dura hasta ~7s (reintentos)
 * - maxInFlightRequests: 1 → orden garantizado por partición
 */

import { Kafka, Consumer } from "kafkajs";
import { CardEvent, TOPICS, createLogger, metrics } from "@io/shared";
import { processWithRetry } from "../processor/retry-handler";

const logger = createLogger("card-processor:consumer");
let consumer: Consumer | null = null;

export async function startConsumer(): Promise<void> {
  const kafka = new Kafka({
    clientId: "card-processor-consumer",
    brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
    retry: { initialRetryTime: 300, retries: 8 },
  });

  consumer = kafka.consumer({
    groupId: "card-processor-group",
    sessionTimeout: 30_000,
    heartbeatInterval: 3_000,
    maxInFlightRequests: 1,
  });

  await consumer.connect();
  logger.info({}, "Kafka consumer connected");

  await consumer.subscribe({
    topic: TOPICS.CARD_REQUESTED,
    fromBeginning: false,
  });

  await consumer.run({
    autoCommit: false,

    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const rawValue = message.value?.toString();
      // offset del PRÓXIMO mensaje — así funciona el commit en Kafka
      const nextOffset = String(Number(message.offset) + 1);

      const commitCurrent = async () => {
        await consumer!.commitOffsets([
          { topic, partition, offset: nextOffset },
        ]);
      };

      // Mensaje vacío — commitear y continuar
      if (!rawValue) {
        logger.warn(
          { topic, partition, offset: message.offset },
          "Empty message — skipping",
        );
        metrics.increment("card.consumer.messages.empty");
        await commitCurrent();
        return;
      }

      // Parsear evento
      let event: CardEvent;
      try {
        event = JSON.parse(rawValue) as CardEvent;
      } catch (parseErr) {
        logger.error(
          {
            topic,
            partition,
            offset: message.offset,
            rawValue: rawValue.slice(0, 200),
            error: String(parseErr),
          },
          "Failed to parse event — skipping malformed message",
        );
        metrics.increment("card.consumer.messages.malformed");
        await commitCurrent(); // mensaje corrupto: no hay nada que reintentar
        return;
      }

      logger.info(
        {
          requestId: event.source,
          eventId: event.id,
          eventType: event.type,
          topic,
          partition,
          offset: message.offset,
        },
        "Message received — starting processing",
      );

      metrics.increment("card.consumer.messages.received");

      try {
        // Heartbeat explícito: el procesamiento puede durar hasta ~7s
        // (1s + 2s + 4s de reintentos). Sin esto el broker puede
        // considerar el consumer muerto y reasignar la partición.
        await heartbeat();

        // processWithRetry maneja todos los errores internamente.
        // Siempre termina: exitosamente o enviando al DLQ.
        await processWithRetry(event);

        // Commit SOLO después de procesar exitosamente o enviar al DLQ
        await commitCurrent();
        metrics.increment("card.consumer.messages.committed");

        logger.info(
          {
            requestId: event.source,
            offset: message.offset,
          },
          "Message processed — offset committed",
        );
      } catch (unexpectedErr) {
        // Error catastrófico no esperado — NO commitear
        // El mensaje se reprocesará en el próximo arranque del consumer
        logger.fatal(
          {
            requestId: event.source,
            offset: message.offset,
            error:
              unexpectedErr instanceof Error
                ? unexpectedErr.message
                : String(unexpectedErr),
          },
          "Unhandled error — offset NOT committed",
        );
        metrics.increment("card.consumer.messages.fatal");
      }
    },
  });

  logger.info(
    { topic: TOPICS.CARD_REQUESTED },
    "Consumer listening for card requests",
  );
}

export async function disconnectConsumer(): Promise<void> {
  if (consumer) {
    await consumer.disconnect();
    consumer = null;
    logger.info({}, "Kafka consumer disconnected");
  }
}
