/**
 * Productor Kafka del card-issuer.
 *
 * Decisiones de diseño:
 * 1. Conexión lazy + singleton — se conecta una sola vez y reutiliza la conexión.
 *    Crear una nueva conexión por request es un anti-patrón costoso.
 *
 * 2. idempotent: true — garantiza que si Kafka recibe el mismo mensaje dos veces
 *    (por retry de red), solo lo escribe una vez.
 *
 * 3. acks: 'all' — el broker solo confirma cuando TODOS los replicas tienen
 *    el mensaje. Máxima durabilidad. En dev con 1 broker no hay diferencia,
 *    pero es la configuración correcta para producción.
 */

import { Kafka, Producer, CompressionTypes } from "kafkajs";
import { CardEvent, createLogger } from "@io/shared";

const logger = createLogger("card-issuer:producer");

let producer: Producer | null = null;

export function createKafkaClient(): Kafka {
  return new Kafka({
    clientId: "card-issuer",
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
        // Key = requestId para garantizar que eventos del mismo flujo
        // vayan a la misma partición (order guarantee)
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
