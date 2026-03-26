/**
 * Base de datos en memoria para el card-issuer.
 *
 * Decisiones de diseño:
 * 1. Map<documentType-documentNumber, CardRecord> — documentType-documentNumber como clave primaria.
 *    Esto hace que la unicidad de tarjeta sea estructuralmente imposible
 *    de violar: si ya existe la clave, no se puede insertar otra.
 *
 * 2. Map<requestId, CardRecord> — índice secundario para consultas por requestId.
 *    Permite consultar el estado sin escanear toda la tabla.
 *
 * 3. El acceso es sincrónico porque es in-memory.
 *    En producción, se reemplaza por PostgreSQL con las mismas firmas
 *    de interfaz pero async — el resto del código no cambia.
 */

import { CardStatus, CardType, CardCurrency, CardDetails } from "@io/shared";

export interface CardRecord {
  requestId: string;
  documentType: string;
  documentNumber: string;
  email: string;
  age: number;
  type: CardType;
  currency: CardCurrency;
  status: CardStatus;
  createdAt: string;
  updatedAt: string;
  card?: CardDetails;
  errorMessage?: string;
  attempts: number;
}

class CardStore {
  // Índice primario: documentType-documentNumber -> record
  // GARANTIZA unicidad: un DNI solo puede tener un registro
  private byDocument = new Map<string, CardRecord>();

  // Índice secundario: requestId -> record
  // Para consultas rápidas por requestId (endpoint de status)
  private byRequestId = new Map<string, CardRecord>();

  /**
   * Guarda una nueva solicitud.
   * LANZA ERROR si el documento ya tiene una tarjeta (activa o en proceso).
   * Esta es la segunda capa de protección contra tarjetas duplicadas.
   */
  save(record: CardRecord): void {
    const key = `${record.documentType}-${record.documentNumber}`;
    if (this.byDocument.has(key)) {
      throw new Error(
        `DUPLICATE_CARD: Document ${key} already has a card record`,
      );
    }
    this.byDocument.set(key, record);
    this.byRequestId.set(record.requestId, record);
  }

  findByDocument(
    documentType: string,
    documentNumber: string,
  ): CardRecord | undefined {
    const key = `${documentType}-${documentNumber}`;
    return this.byDocument.get(key);
  }

  findByRequestId(requestId: string): CardRecord | undefined {
    return this.byRequestId.get(requestId);
  }

  updateStatus(requestId: string, update: Partial<CardRecord>): boolean {
    const record = this.byRequestId.get(requestId);
    if (!record) return false;

    const updated = {
      ...record,
      ...update,
      updatedAt: new Date().toISOString(),
    };
    this.byDocument.set(
      `${record.documentType}-${record.documentNumber}`,
      updated,
    );
    this.byRequestId.set(requestId, updated);
    return true;
  }

  findAll(): CardRecord[] {
    return Array.from(this.byDocument.values());
  }

  count(): number {
    return this.byDocument.size;
  }
}

export const cardStore = new CardStore();
