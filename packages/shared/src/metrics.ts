/**
 * Métricas de observabilidad en memoria.
 * En producción esto se reemplaza por Prometheus / Datadog.
 * Expone un endpoint /metrics para emular metricas sencillas para la prueba.
 */

interface Counter {
  [key: string]: number;
}

interface Timing {
  count: number;
  total: number;
  min: number;
  max: number;
}

class Metrics {
  private counters: Counter = {};
  private timings: Map<string, Timing> = new Map();
  private startTime = Date.now();

  increment(key: string, value = 1): void {
    this.counters[key] = (this.counters[key] ?? 0) + value;
  }

  timing(key: string, durationMs: number): void {
    const existing = this.timings.get(key) ?? {
      count: 0,
      total: 0,
      min: Infinity,
      max: -Infinity,
    };
    this.timings.set(key, {
      count: existing.count + 1,
      total: existing.total + durationMs,
      min: Math.min(existing.min, durationMs),
      max: Math.max(existing.max, durationMs),
    });
  }

  snapshot(): Record<string, unknown> {
    const timingSnapshot: Record<string, unknown> = {};
    for (const [key, t] of this.timings.entries()) {
      timingSnapshot[key] = {
        count: t.count,
        avg_ms: t.count > 0 ? Math.round(t.total / t.count) : 0,
        min_ms: t.min === Infinity ? 0 : t.min,
        max_ms: t.max === -Infinity ? 0 : t.max,
      };
    }
    return {
      uptime_seconds: Math.floor((Date.now() - this.startTime) / 1000),
      counters: { ...this.counters },
      timings: timingSnapshot,
    };
  }

  reset(): void {
    this.counters = {};
    this.timings.clear();
  }
}

// Singleton — compartido en el proceso
export const metrics = new Metrics();
