/**
 * Lógica de simulación del proveedor externo de tarjetas (ej: Visa).
 *
 * Decisiones de diseño:
 *
 * 1. simulateExternalProvider() — simula la latencia real de un proveedor (200-500ms)
 *    y tiene un 35% de probabilidad de fallo para que los reintentos ocurran frecuentemente
 *    en pruebas. En producción sería ~0.1%.
 *
 * 2. forceError flag — permite forzar fallos desde el payload para pruebas
 *    determinísticas. Sin este flag, es imposible probar el camino de DLQ de
 *    forma reproducible.
 *
 * 3. generateCardData() — genera datos de tarjeta realistas:
 *    - Número con algoritmo de Luhn (válido para Visa)
 *    - CVV de 3 dígitos
 *    - Vencimiento a 3 años (estándar de la industria)
 *
 * 4. Los datos sensibles (CVV, número completo) NUNCA se loggean.
 *    PCI DSS prohíbe almacenar/loggear CVV y números completos de tarjeta.
 */

import { v4 as uuidv4 } from "uuid";
import {
  CardDetails,
  generateLuhnCardNumber,
  generateCVV,
  getExpirationDate,
} from "@io/shared";

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Simula la llamada al proveedor externo de tarjetas.
 * @param forceError - Si true, siempre falla (para testing)
 * @throws Error si el proveedor externo no responde correctamente
 */
export async function simulateExternalProvider(
  forceError = false,
): Promise<void> {
  // Simular latencia de red real: entre 200ms y 500ms
  const latency = Math.floor(Math.random() * 300) + 200;
  await sleep(latency);

  // Si forceError está activo, siempre fallar
  if (forceError) {
    throw new Error("External provider: forced error for testing");
  }

  // 35% de probabilidad de fallo aleatorio
  // Simula timeouts, errores de red, o respuestas del proveedor
  if (Math.random() < 0.35) {
    const errors = [
      "External provider: connection timeout",
      "External provider: service unavailable (503)",
      "External provider: rate limit exceeded",
      "External provider: internal server error",
    ];
    const msg = errors[Math.floor(Math.random() * errors.length)];
    throw new Error(msg);
  }
}

/**
 * Genera los datos de una nueva tarjeta.
 * En un sistema real, estos datos vendrían del proveedor externo.
 */
export function generateCardData(): CardDetails {
  return {
    id: uuidv4(),
    cardNumber: generateLuhnCardNumber(), // Visa, 16 dígitos, Luhn válido
    expirationDate: getExpirationDate(3), // 3 años desde hoy
    cvv: generateCVV(), // 3 dígitos — NUNCA loggear
  };
}
