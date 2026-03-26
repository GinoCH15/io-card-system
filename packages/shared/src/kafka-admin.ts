/**
 * Utilidad para crear tópicos Kafka al arrancar.
 *
 * ¿Por qué crear tópicos explícitamente y no depender de auto-create?
 *
 * En KRaft mode, auto-create tiene una race condition:
 * el broker puede reportar "healthy" antes de que los metadatos
 * de las particiones estén disponibles. Cuando el producer idempotente
 * intenta publicar en un tópico recién creado, puede recibir:
 * "KafkaJSProtocolError: This server does not host this topic-partition"
 *
 * Solución: crear los tópicos con la Admin API usando waitForLeaders: true,
 * que bloquea hasta que cada partición tiene un líder elegido.
 * Además, creamos un nuevo cliente Kafka en cada reintento para evitar
 * usar un objeto Admin en estado corrupto tras un error de conexión.
 */

import { Kafka, Admin, ITopicConfig } from "kafkajs";
import { TOPICS } from "./events";
import { createLogger } from "./logger";

const logger = createLogger("kafka-admin");

const TOPIC_CONFIGS: ITopicConfig[] = [
  {
    topic: TOPICS.CARD_REQUESTED,
    numPartitions: 3,
    replicationFactor: 1,
    configEntries: [
      // 7 días — estándar financiero para auditoría
      { name: "retention.ms", value: String(7 * 24 * 60 * 60 * 1000) },
    ],
  },
  {
    topic: TOPICS.CARD_ISSUED,
    numPartitions: 3,
    replicationFactor: 1,
    configEntries: [
      { name: "retention.ms", value: String(7 * 24 * 60 * 60 * 1000) },
    ],
  },
  {
    topic: TOPICS.CARD_DLQ,
    numPartitions: 1, // DLQ con 1 partición — fácil de monitorear y procesar en orden
    replicationFactor: 1,
    configEntries: [
      // 30 días — dar tiempo al equipo de operaciones para hacer replay
      { name: "retention.ms", value: String(30 * 24 * 60 * 60 * 1000) },
    ],
  },
];

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Crea un cliente Admin nuevo. Se llama en cada reintento para garantizar
 * que usamos un objeto limpio, no uno en estado de error.
 */
function createAdminClient(broker: string): Admin {
  const kafka = new Kafka({
    clientId: `kafka-admin-init-${Date.now()}`, // clientId único por intento
    brokers: [broker],
    logLevel: 0, // silenciar logs internos de KafkaJS — usamos el nuestro
    retry: {
      initialRetryTime: 300,
      retries: 3,
    },
  });
  return kafka.admin();
}

/**
 * Garantiza que los tópicos existen y tienen líderes de partición antes de
 * que el servicio empiece a producir o consumir mensajes.
 *
 * @param broker     - dirección del broker, ej: "localhost:9092"
 * @param maxRetries - intentos máximos antes de lanzar error (default: 12)
 */
export async function ensureTopicsExist(
  broker: string,
  maxRetries = 12,
): Promise<void> {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    // Nuevo cliente en cada intento — evita reutilizar un objeto en estado inválido
    const admin = createAdminClient(broker);

    try {
      logger.info(
        { attempt, maxRetries, broker },
        "Connecting to Kafka Admin API...",
      );
      await admin.connect();

      // 1. Ver qué tópicos ya existen
      const existing = await admin.listTopics();
      const toCreate = TOPIC_CONFIGS.filter((t) => !existing.includes(t.topic));

      // 2. Crear los que faltan — waitForLeaders: true es el fix central
      if (toCreate.length > 0) {
        logger.info(
          { topics: toCreate.map((t) => t.topic) },
          "Creating missing topics...",
        );
        await admin.createTopics({
          topics: toCreate,
          waitForLeaders: true, // CRÍTICO: bloquea hasta que haya líderes de partición
          timeout: 15_000,
        });
        logger.info(
          { topics: toCreate.map((t) => t.topic) },
          "Topics created successfully",
        );
      } else {
        logger.info({ existing }, "All required topics already exist");
      }

      // 3. Verificación explícita: confirmar que todas las particiones tienen líder
      //    (leader === -1 significa que aún no hay líder elegido)
      const metadata = await admin.fetchTopicMetadata({
        topics: TOPIC_CONFIGS.map((t) => t.topic),
      });

      const notReady = metadata.topics.filter((t) =>
        t.partitions.some((p) => p.leader === -1),
      );

      if (notReady.length > 0) {
        throw new Error(
          `Partitions without leader: ${notReady.map((t) => t.name).join(", ")}`,
        );
      }

      logger.info(
        {
          topics: metadata.topics.map((t) => ({
            name: t.name,
            partitions: t.partitions.length,
            leaders: t.partitions.map(
              (p) => `${p.partitionId}:broker${p.leader}`,
            ),
          })),
        },
        "All topics ready — partition leaders confirmed",
      );

      await admin.disconnect();
      return; // ← Éxito, salir
    } catch (err) {
      // Desconectar de forma segura — ignorar error si ya está desconectado
      try {
        await admin.disconnect();
      } catch {
        /* no-op */
      }

      const retryIn = attempt * 1_500; // backoff lineal: 1.5s, 3s, 4.5s...

      if (attempt === maxRetries) {
        // Se agotaron los intentos — lanzar para que el proceso falle con mensaje claro
        throw new Error(
          `[kafka-admin] Kafka not ready after ${maxRetries} attempts. ` +
            `Last error: ${err instanceof Error ? err.message : String(err)}\n` +
            `Make sure Kafka is running: docker-compose up -d && docker-compose ps`,
        );
      }

      logger.warn(
        {
          attempt,
          maxRetries,
          retryInMs: retryIn,
          error: err instanceof Error ? err.message : String(err),
        },
        "Kafka not ready — retrying...",
      );

      await sleep(retryIn);
    }
  }
}
