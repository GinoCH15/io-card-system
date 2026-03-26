/**
 * Contratos de eventos basados en CloudEvents spec.
 * Fuente de verdad única para issuer y processor.
 * Cambiar aquí garantiza que ambos servicios usen el mismo contrato.
 */

// ─── Tópicos Kafka ──────────────────────────────────────────────────────────
export const TOPICS = {
  CARD_REQUESTED: "io.card.requested.v1",
  CARD_ISSUED: "io.cards.issued.v1",
  CARD_DLQ: "io.card.requested.v1.dlq",
} as const;

export type TopicValue = (typeof TOPICS)[keyof typeof TOPICS];

// ─── Estados de la solicitud ────────────────────────────────────────────────
export type CardStatus = "PENDING" | "ISSUED" | "FAILED";

// ─── Tipo de tarjeta y moneda ────────────────────────────────────────────────
export type CardType = "VISA";
export type CardCurrency = "PEN" | "USD";

// ─── Datos de la tarjeta emitida ─────────────────────────────────────────────
export interface CardDetails {
  id: string; // UUID de la tarjeta
  cardNumber: string; // 16 dígitos, Luhn válido (se loggea enmascarado)
  expirationDate: string; // MM/YY
  cvv: string; // 3 dígitos (NUNCA se loggea — PCI DSS)
}

// ─── Información del error (para reintentos y DLQ) ────────────────────────────
export interface EventError {
  message: string;
  attempts: number;
  failedAt: string; // ISO 8601
  originalTopic: string;
  stack?: string; // solo en desarrollo
}

// ─── Datos del evento de solicitud ───────────────────────────────────────────
export interface CardEventData {
  // Datos del cliente
  customer: {
    documentType: string; // DNI, CE, PASSPORT
    documentNumber: string; // DNI: 8 dígitos
    fullName: string;
    email: string;
    age: number;
  };

  product: {
    type: CardType;
    currency: CardCurrency;
  };

  // Datos de control
  requestId: string; // UUID que identifica la solicitud HTTP
  status: CardStatus;
  forceError?: boolean; // Flag para forzar error en pruebas
  attempts?: number; // Intentos realizados (incluido en ISSUED y DLQ para trazabilidad)

  // Datos de la tarjeta (solo en eventos ISSUED)
  card?: CardDetails;

  // Datos del error (solo en eventos FAILED / DLQ)
  error?: EventError;
}

// ─── Estructura CloudEvents ───────────────────────────────────────────────────
export interface CardEvent {
  id: number; // auto-incremental por ejecución (trazabilidad de orden)
  specversion: "1.0"; // CloudEvents spec version
  source: string; // requestId — UUID compartido que une todos los eventos del mismo flujo
  type: TopicValue;
  time: string; // ISO 8601 — auditoría obligatoria en banca
  datacontenttype: "application/json";
  data: CardEventData;
}
