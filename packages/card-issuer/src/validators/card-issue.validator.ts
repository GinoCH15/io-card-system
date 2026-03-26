/**
 * Validaciones del payload de emisión de tarjeta.
 *
 * Se usa Zod porque:
 * 1. Los errores son explícitos y estructurados — un 400 genérico no sirve en banca.
 * 2. TypeScript infiere automáticamente los tipos desde el schema.
 * 3. Fácil de extender con nuevas reglas sin tocar la lógica de negocio.
 *
 * Reglas de negocio implementadas aquí:
 * - DNI: exactamente 8 dígitos numéricos (formato peruano)
 * - Email: formato RFC válido
 * - Age: mínimo 18 años (requisito para apertura de cuenta bancaria en Perú)
 * - Type: solo VISA (según enunciado)
 * - Currency: solo PEN o USD (según enunciado)
 */

import { z } from "zod";

export const CardIssueSchema = z.object({
  customer: z.object({
    documentType: z
      .string({ required_error: "documentType is required" })
      .regex(
        /^(DNI|CE|PASSPORT)$/,
        "documentType must be one of: DNI, CE, PASSPORT",
      ),
    documentNumber: z
      .string({ required_error: "documentNumber is required" })
      .regex(
        /^\d{8}$/,
        "documentNumber must be exactly 8 numeric digits (DNI format)",
      ),
    fullName: z
      .string({ required_error: "fullName is required" })
      .min(3, "fullName must be at least 3 characters long")
      .max(100, "fullName must be at most 100 characters long"),
    email: z
      .string({ required_error: "email is required" })
      .email("email must be a valid email address"),
    age: z
      .number({ required_error: "age is required" })
      .int("age must be an integer")
      .min(18, "age must be at least 18 years old")
      .max(120, "age must be a valid age"),
  }),
  product: z.object({
    type: z.literal("VISA", {
      errorMap: () => ({ message: "type must be VISA" }),
    }),

    currency: z.enum(["PEN", "USD"], {
      errorMap: () => ({ message: "currency must be PEN or USD" }),
    }),
  }),
  // Flag opcional para forzar error en pruebas
  forceError: z.boolean().optional().default(false),
});

export type CardIssueInput = z.infer<typeof CardIssueSchema>;
