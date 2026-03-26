/**
 * Consumer de resultados del card-issuer.
 *
 * Escucha los tópicos de resultado publicados por el card-processor
 * y actualiza el store local del issuer para que GET /cards/:requestId
 * refleje el estado real (ISSUED o FAILED) en lugar de quedarse en PENDING.
 *
 */

import { Kafka, Consumer } from "kafkajs";
import { CardEvent, TOPICS, createLogger, metrics } from "@io/shared";
import { cardStore } from "../db/card-store";

const logger = createLogger("card-issuer:result-consumer");
let consumer: Consumer | null = null;

export async function startResultConsumer(): Promise<void> {
  const kafka = new Kafka({
    clientId: "card-issuer-result-consumer",
    brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
    retry: { initialRetryTime: 300, retries: 8 },
  });

  consumer = kafka.consumer({
    groupId: "card-issuer-result-group",
    sessionTimeout: 30_000,
    heartbeatInterval: 3_000,
    maxInFlightRequests: 1,
  });

  await consumer.connect();
  logger.info({}, "Kafka consumer connected");

  await consumer.subscribe({ topic: TOPICS.CARD_ISSUED, fromBeginning: false });
  await consumer.subscribe({ topic: TOPICS.CARD_DLQ, fromBeginning: false });

  logger.info(
    { topics: [TOPICS.CARD_ISSUED, TOPICS.CARD_DLQ] },
    "Result consumer subscribed",
  );

  await consumer.run({
    autoCommit: false,

    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString();

      const nextOffset = String(Number(message.offset) + 1);

      const commitCurrent = async () => {
        await consumer!.commitOffsets([
          { topic, partition, offset: nextOffset },
        ]);
      };

      if (!rawValue) {
        logger.warn(
          { topic, partition, offset: message.offset },
          "Empty message — skipping",
        );
        metrics.increment("card.issuer.consumer.messages.empty");
        await commitCurrent();
        return;
      }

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
        metrics.increment("card.issuer.consumer.messages.malformed");
        await commitCurrent();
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

      const requestId = event.source;

      try {
        if (event.type === TOPICS.CARD_ISSUED) {
          // Actualizar store del issuer → ISSUED con datos de tarjeta
          const updated = cardStore.updateStatus(requestId, {
            status: "ISSUED",
            card: event.data.card,
            attempts: event.data.attempts ?? 1,
          });

          if (updated) {
            metrics.increment("card.issuer.store.issued");
            logger.info(
              { requestId, cardId: event.data.card?.id },
              "Store updated → ISSUED",
            );
          } else {
            logger.warn(
              { requestId },
              "ISSUED event for unknown requestId — ignored",
            );
          }
        } else if (event.type === TOPICS.CARD_DLQ) {
          // Actualizar store del issuer → FAILED con mensaje de error
          const updated = cardStore.updateStatus(requestId, {
            status: "FAILED",
            errorMessage:
              event.data.error?.message ??
              "Processing failed after max retries",
            attempts: event.data.error?.attempts ?? 4,
          });

          if (updated) {
            metrics.increment("card.issuer.store.failed");
            logger.warn(
              {
                requestId,
                attempts: event.data.error?.attempts,
                errorMessage: event.data.error?.message,
              },
              "Store updated → FAILED",
            );
          } else {
            logger.warn(
              { requestId },
              "DLQ event for unknown requestId — ignored",
            );
          }
        }

        await commitCurrent();
      } catch (err) {
        // No commitear — se reprocesará al reiniciar
        logger.error(
          {
            requestId,
            error: String(err),
          },
          "Error updating issuer store — offset NOT committed",
        );
      }
    },
  });
}

export async function disconnectResultConsumer(): Promise<void> {
  if (consumer) {
    await consumer.disconnect();
    consumer = null;
    logger.info({}, "Result consumer disconnected");
  }
}
