/**
 * Logger estructurado en JSON.
 * Los logs DEBEN ser JSON para poder ser indexados
 * por herramientas como Datadog, Splunk o CloudWatch.
 * Un console.log() en texto plano es inbuscable en producción.
 */

export type LogLevel = "debug" | "info" | "warn" | "error" | "fatal";

interface LogEntry {
  timestamp: string;
  level: LogLevel;
  service: string;
  message: string;
  [key: string]: unknown;
}

function log(
  level: LogLevel,
  service: string,
  context: Record<string, unknown>,
  message: string,
): void {
  const entry: LogEntry = {
    timestamp: new Date().toISOString(),
    level,
    service,
    message,
    ...sanitize(context),
  };
  // Errores y fatales van a stderr para que sistemas de monitoreo los detecten
  const output =
    level === "error" || level === "fatal" ? process.stderr : process.stdout;
  output.write(JSON.stringify(entry) + "\n");
}

/**
 * Sanitiza campos sensibles antes de loggear.
 * PCI DSS prohíbe loggear CVV, número completo de tarjeta,
 * y datos de autenticación.
 */
function sanitize(context: Record<string, unknown>): Record<string, unknown> {
  const SENSITIVE_KEYS = ["cvv", "password", "token", "secret"];
  const result: Record<string, unknown> = {};

  for (const [key, value] of Object.entries(context)) {
    if (SENSITIVE_KEYS.includes(key.toLowerCase())) {
      result[key] = "[REDACTED]";
    } else if (key === "cardNumber" && typeof value === "string") {
      // Mostrar solo últimos 4 dígitos — estándar PCI DSS
      result[key] = `****-****-****-${value.slice(-4)}`;
    } else {
      result[key] = value;
    }
  }
  return result;
}

export function createLogger(service: string) {
  return {
    debug: (ctx: Record<string, unknown>, msg: string) =>
      log("debug", service, ctx, msg),
    info: (ctx: Record<string, unknown>, msg: string) =>
      log("info", service, ctx, msg),
    warn: (ctx: Record<string, unknown>, msg: string) =>
      log("warn", service, ctx, msg),
    error: (ctx: Record<string, unknown>, msg: string) =>
      log("error", service, ctx, msg),
    fatal: (ctx: Record<string, unknown>, msg: string) =>
      log("fatal", service, ctx, msg),
  };
}

export type Logger = ReturnType<typeof createLogger>;
