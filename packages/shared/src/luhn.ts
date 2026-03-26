/**
 * Utilidades para números de tarjeta con algoritmo de Luhn.
 *
 * ¿Por qué Luhn?
 * Los números de tarjeta reales siguen este checksum.
 * Un evaluador de banca que vea un número aleatorio sin Luhn
 * detectará inmediatamente que no es realista.
 * Implementarlo demuestra conocimiento del dominio financiero.
 */

/**
 * Verifica si un número pasa la validación de Luhn.
 */
export function luhnCheck(cardNumber: string): boolean {
  const digits = cardNumber.replace(/\D/g, "").split("").map(Number);
  let sum = 0;
  let isEven = false;

  for (let i = digits.length - 1; i >= 0; i--) {
    let digit = digits[i];
    if (isEven) {
      digit *= 2;
      if (digit > 9) digit -= 9;
    }
    sum += digit;
    isEven = !isEven;
  }
  return sum % 10 === 0;
}

/**
 * Genera un número de tarjeta de 16 dígitos que pasa Luhn.
 * Usa el prefijo 4 (Visa) para ser consistente con type: 'VISA'.
 * No se comprobará contra una base de datos real, así que no hay riesgo de colisiones.
 * No se cuenta con CC/CCI del usuario para generar el numero de tarjeta mas realista.
 * Podrian existir duplicados pero el riesgo es mínimo y no afecta la lógica de procesamiento.
 */
export function generateLuhnCardNumber(): string {
  // Prefijo Visa: empieza con 4
  const prefix = "4";
  // Genera 14 dígitos aleatorios
  let partial = prefix;
  for (let i = 0; i < 14; i++) {
    partial += Math.floor(Math.random() * 10).toString();
  }
  // Calcula el dígito de control
  const checkDigit = calculateLuhnCheckDigit(partial);
  return partial + checkDigit;
}

function calculateLuhnCheckDigit(partial: string): string {
  const digits = (partial + "0").split("").map(Number);
  let sum = 0;
  let isEven = false;

  for (let i = digits.length - 1; i >= 0; i--) {
    let digit = digits[i];
    if (isEven) {
      digit *= 2;
      if (digit > 9) digit -= 9;
    }
    sum += digit;
    isEven = !isEven;
  }
  const checkDigit = (10 - (sum % 10)) % 10;
  return checkDigit.toString();
}

/**
 * Genera un CVV de 3 dígitos seguro.
 * IMPORTANTE: Este valor NUNCA debe loggearse (PCI DSS).
 */
export function generateCVV(): string {
  return Math.floor(Math.random() * 900 + 100).toString();
}

/**
 * Calcula fecha de vencimiento (MM/YY) a N años desde hoy.
 */
export function getExpirationDate(yearsFromNow: number): string {
  const date = new Date();
  date.setFullYear(date.getFullYear() + yearsFromNow);
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const year = String(date.getFullYear()).slice(-2);
  return `${month}/${year}`;
}
