/**
 * Productor Kafka del card-processor.
 * Idéntico al del issuer en configuración — mismo nivel de garantías.
 */

import { Kafka, Producer, CompressionTypes } from "kafkajs";
import { CardEvent, createLogger } from "@io/shared";

const logger = createLogger("card-processor:producer");

let producer: Producer | null = null;

export function createKafkaClient(): Kafka {
  return new Kafka({
    clientId: "card-processor-producer",
    brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
    // Reintentos de conexión con backoff
    retry: {
      initialRetryTime: 300,
      retries: 8,
    },
  });
}

export async function getProducer(): Promise<Producer> {
  if (producer) return producer;

  const kafka = createKafkaClient();
  producer = kafka.producer({
    idempotent: true,
    transactionTimeout: 30000,
    allowAutoTopicCreation: false, // Los tópicos se crean en bootstrap con ensureTopicsExist
  });

  await producer.connect();
  logger.info({}, "Kafka producer connected");
  return producer;
}

export async function publishEvent(
  topic: string,
  event: CardEvent,
): Promise<void> {
  const p = await getProducer();

  await p.send({
    topic,
    compression: CompressionTypes.GZIP,
    messages: [
      {
        key: event.source,
        value: JSON.stringify(event),
        headers: {
          "content-type": "application/json",
          "event-type": event.type,
          "event-source": event.source,
          "event-time": event.time,
        },
      },
    ],
  });

  logger.info(
    {
      topic,
      eventId: event.id,
      requestId: event.source,
      eventType: event.type,
    },
    "Event published to Kafka",
  );
}

export async function disconnectProducer(): Promise<void> {
  if (producer) {
    await producer.disconnect();
    producer = null;
    logger.info({}, "Kafka producer disconnected");
  }
}
