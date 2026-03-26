/**
 * Base de datos en memoria del card-processor.
 *
 * Nota: En producción, issuer y processor compartirían la misma BD (PostgreSQL).
 * En este ejercicio cada servicio tiene su propio store in-memory,
 * que se actualiza vía Kafka (event-driven) — simula el patrón CQRS:
 * el processor proyecta su propia vista del estado.
 */

import { CardStatus, CardDetails } from "@io/shared";

export interface ProcessorCardRecord {
  requestId: string;
  documentType: string;
  documentNumber: string;
  status: CardStatus;
  attempts: number;
  card?: CardDetails;
  errorMessage?: string;
  processedAt?: string;
  createdAt: string;
  updatedAt: string;
}

class ProcessorCardStore {
  private byRequestId = new Map<string, ProcessorCardRecord>();

  upsert(record: Omit<ProcessorCardRecord, "createdAt">): void {
    const newRecord = {
      ...record,
      createdAt:
        this.byRequestId.get(record.requestId)?.createdAt ??
        new Date().toISOString(),
    };
    this.byRequestId.set(record.requestId, newRecord);
  }

  findByRequestId(requestId: string): ProcessorCardRecord | undefined {
    return this.byRequestId.get(requestId);
  }

  update(requestId: string, update: Partial<ProcessorCardRecord>): boolean {
    const existing = this.byRequestId.get(requestId);
    if (!existing) return false;
    this.byRequestId.set(requestId, {
      ...existing,
      ...update,
      updatedAt: new Date().toISOString(),
    });
    return true;
  }

  findAll(): ProcessorCardRecord[] {
    return Array.from(this.byRequestId.values());
  }
}

export const processorCardStore = new ProcessorCardStore();
