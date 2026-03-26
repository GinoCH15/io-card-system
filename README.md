# IO Card System — Prueba Técnica Backend Engineer

Sistema de emisión de tarjetas para un neobanco peruano IO, basado en **arquitectura event-driven** con Kafka. Implementado con **Node.js 20 + TypeScript**.

---

## Arquitectura

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Cliente (HTTP)                              │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ POST /cards/issue
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      card-issuer  :3001                             │
│                                                                     │
│  1. Valida payload (Zod)                                            │
│  2. Verifica unicidad de tarjeta (2 capas)                          │
│  3. Genera requestId (UUID)                                         │
│  4. Persiste en DB (in-memory)        ← ANTES de publicar a Kafka   │
│  5. Publica evento CloudEvent                                       │
│  6. Responde { requestId, status: PENDING }                         │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ io.card.requested.v1
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                         Apache Kafka                                │
│                                                                     │
│   io.card.requested.v1    ──► card-processor                        │
│   io.cards.issued.v1      ◄── card-processor (éxito)                │
│   io.card.requested.v1.dlq◄── card-processor (máx reintentos)       │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ consume (autoCommit: false)
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    card-processor  :3002                            │
│                                                                     │
│  1. Consume evento (commit manual)                                  │
│  2. Llama proveedor externo (200-500ms latencia, 40% fallo)         │
│  3. Reintento con backoff: 1s → 2s → 4s (máx 3 reintentos)         │
│  4a. Éxito → genera tarjeta (Luhn) → publica io.cards.issued.v1     │
│  4b. Fallo → publica io.card.requested.v1.dlq con metadata          │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Estructura del Proyecto

```
io-card-system/
├── packages/
│   ├── shared/                     ← Tipos y utilidades compartidas
│   │   └── src/
│   │       ├── events.ts           ← Contratos CloudEvents
│   │       ├── logger.ts           ← Logger JSON estructurado (PCI DSS safe)
│   │       ├── metrics.ts          ← Métricas en memoria
│   │       └── luhn.ts             ← Algoritmo Luhn + generación de tarjetas
│   │
│   ├── card-issuer/                ← REST API
│   │   └── src/
│   │       ├── index.ts            ← Entry point + graceful shutdown
│   │       ├── routes/             ← POST /cards/issue, GET /cards/:id
│   │       ├── middleware/         ← Error handler, request logger
│   │       ├── validators/         ← Zod schemas
│   │       ├── db/                 ← Store in-memory (dual index)
│   │       └── kafka/              ← Productor (idempotent)
│   │
│   └── card-processor/             ← Consumer Kafka
│       └── src/
│           ├── index.ts            ← Entry point + health server
│           ├── processor/          ← Lógica de negocio + reintentos
│           ├── db/                 ← Store in-memory
│           └── kafka/              ← Consumer (autoCommit=false) + productor
│
├── docker-compose.yml              ← Kafka + Kafka UI
├── tsconfig.base.json
└── README.md
```

---

## Prerrequisitos

- **Node.js** ≥ 20
- **npm** ≥ 10
- **Docker** + **Docker Compose**

---

## Ejecución

### 1. Levantar infraestructura

```bash
docker-compose up -d
```

Esto levanta tres contenedores en orden:

1. **`io-kafka`** — el broker Kafka en modo KRaft
2. **`io-kafka-init`** — crea los tópicos explícitamente una vez que Kafka está healthy
3. **`io-kafka-ui`** — interfaz web en http://localhost:8080

Verificar que todo esté listo:

```bash
docker-compose ps
# io-kafka debe estar "healthy"
# io-kafka-init debe estar "exited (0)" — corrió, creó los tópicos y terminó
```

### 2. Instalar dependencias

```bash
npm install
```

### 3. Iniciar los servicios (terminales separadas)

> `ts-node-dev` + `tsconfig-paths` resuelve `@io/shared` directamente desde `src/`. No es necesario compilar para desarrollo.

**Terminal 1 — card-issuer (REST API :3001):**

```bash
npm run dev:issuer
```

Deberías ver en los logs:

```
{"level":"info","service":"kafka-admin","message":"All topics ready — partition leaders confirmed"}
{"level":"info","service":"card-issuer","message":"card-issuer started","port":3001}
```

**Terminal 2 — card-processor (Consumer Kafka, health :3002):**

```bash
npm run dev:processor
```

Deberías ver:

```
{"level":"info","service":"kafka-admin","message":"All topics ready — partition leaders confirmed"}
{"level":"info","service":"card-processor:consumer","message":"Consumer listening for card requests"}
{"level":"info","service":"card-processor","message":"card-processor ready"}
```

### Para producción (build + start)

```bash
# Compila shared primero, luego los servicios
npm run build

# Ejecutar
node -r tsconfig-paths/register packages/card-issuer/dist/index.js
node -r tsconfig-paths/register packages/card-processor/dist/index.js
```

---

## Uso y ejemplos

### Emitir una tarjeta (flujo normal)

```bash
curl -X POST http://localhost:3001/cards/issue \
  -H "Content-Type: application/json" \
  -d '{
        "customer": {
            "fullName": "joven cliente5",
            "documentType": "DNI",
            "documentNumber": "12345676",
            "email": "joven.1@example.com",
            "age": 29
        },
        "product": {
            "type": "VISA",
            "currency": "USD"
        },
        "forceError": false
      }'
```

Respuesta `202 Accepted`:

```json
{
  "requestId": "a1b2c3d4-...",
  "status": "PENDING",
  "message": "Card issue request received. Processing asynchronously."
}
```

### Forzar fallo y ver reintentos → DLQ

```bash
curl -X POST http://localhost:3001/cards/issue \
  -H "Content-Type: application/json" \
  -d '{
        "customer": {
            "fullName": "joven cliente5",
            "documentType": "DNI",
            "documentNumber": "12345676",
            "email": "joven.1@example.com",
            "age": 29
        },
        "product": {
            "type": "VISA",
            "currency": "USD"
        },
        "forceError": true
      }'
```

El processor reintentará 3 veces (1s → 2s → 4s) y luego publicará al DLQ.

### Intentar duplicar tarjeta (debe rechazarse con 409)

```bash
# Segunda solicitud con el mismo DNI — debe fallar
curl -X POST http://localhost:3001/cards/issue \
  -H "Content-Type: application/json" \
  -d '{
        "customer": {
            "fullName": "joven cliente5",
            "documentType": "DNI",
            "documentNumber": "12345676",
            "email": "joven.1@example.com",
            "age": 29
        },
        "product": {
            "type": "VISA",
            "currency": "USD"
        },
        "forceError": false
      }'
```

Respuesta `409 Conflict`:

```json
{
  "error": "CARD_ALREADY_EXISTS",
  "message": "This customer already has a card issued or in process"
}
```

### Consultar estado de una solicitud

```bash
curl http://localhost:3001/cards/{requestId}
```

### Listar todas las solicitudes

```bash
curl http://localhost:3001/cards
```

### Health checks

```bash
curl http://localhost:3001/health   # card-issuer
curl http://localhost:3002/health   # card-processor
```

### Métricas

```bash
curl http://localhost:3001/metrics
curl http://localhost:3002/metrics
```

Ejemplo de respuesta:

```json
{
  "uptime_seconds": 120,
  "counters": {
    "card.requests.total": 5,
    "card.requests.duplicate": 1,
    "card.processing.success": 3,
    "card.processing.failed": 1,
    "card.dlq.published": 1,
    "card.processing.retry.attempt_1": 2,
    "card.processing.retry.attempt_2": 1,
    "card.processing.retry.attempt_3": 1
  },
  "timings": {
    "card.requests.duration": {
      "count": 5,
      "avg_ms": 45,
      "min_ms": 12,
      "max_ms": 120
    },
    "card.processing.duration": {
      "count": 4,
      "avg_ms": 3200,
      "min_ms": 350,
      "max_ms": 7800
    }
  }
}
```

---

## Monitoreo — Kafka UI

Abrir **http://localhost:8080** en el navegador.

Desde Kafka UI se puede:

- Ver los tópicos: `io.card.requested.v1`, `io.cards.issued.v1`, `io.card.requested.v1.dlq`
- Inspeccionar cada mensaje con su payload completo
- Ver el lag del consumer group `card-processor-group`
- Verificar mensajes en el DLQ

---

## Validaciones de negocio implementadas

| Regla                           | Implementación                                           |
| ------------------------------- | -------------------------------------------------------- |
| Tipo de documento               | Zod regex `/^(DNI|CE|PASSPORT)$/`                        |
| Documento = 8 dígitos numéricos | Zod regex `/^\d{8}$/`                                    |
| Nombre completo                 | Zod `.min(3)`  `.max(100)`                               |
| Email válido                    | Zod `.email()`                                           |
| Edad mínima 18 años             | Zod `.min(18)`                                           |
| Type = solo VISA                | Zod `z.literal('VISA')`                                  |
| Currency = PEN o USD            | Zod `z.enum(['PEN','USD'])`                              |
| Un cliente = una tarjeta        | Validación en route + constraint en Map (clave primaria) |
| Reintentos: 1s → 2s → 4s, máx 3 | `retry.strategy.ts`                                      |
| CVV nunca loggeado              | Logger sanitiza campos sensibles (PCI DSS)               |
| Número tarjeta enmascarado      | Solo últimos 4 dígitos en logs y respuestas              |
| Número Luhn válido              | `luhn.ts` — algoritmo de checksum                        |
| Persistir antes de Kafka        | `cards.route.ts` — save() antes de publishEvent()        |
| Commit manual de offsets        | `consumer.ts` — autoCommit: false                        |
| Graceful shutdown               | SIGTERM/SIGINT handlers en ambos servicios               |

---

## Decisiones de diseño clave

### ¿Por qué monorepo?

```
Porque tienes 2 servicios (card-issuer y card-processor) que comparten tipos TypeScript (contratos de eventos, estructuras de datos). Un monorepo evita duplicar contratos y garantiza que ambos servicios hablen el mismo "idioma" en Kafka. Esto en realidad podría emular el funcionamiento de una arquitectura de microservicios.
```

### ¿Por qué separar en packages/shared?

```
Aprovechando la elección de monorepo, si en el futuro cambia el contrato del evento, lo cambias en un solo lugar. Los contratos de eventos son como APIs públicas: un cambio sin control puede romper varios servicios.
```

### ¿Por qué Kafka UI?

```
A fin de asegurar un "Monitoreo claro obligatorio". Kafka UI ofrece una solución directa y sencilla para visualizar el DLQ, los mensajes, los reintentos. Otro medio de visualización de estas "métricas" se habilitó mediante un GET en el servicio.
```

### ¿Por qué dos capas para la unicidad de tarjeta?

```
Capa 1: cardStore.findByDocument() antes del save() → respuesta rápida 409
Capa 2: Map con documentType como clave → lanza error si se intenta insertar duplicado
```

Las race conditions en sistemas distribuidos hacen que la validación en código pueda fallar. La estructura de datos (Map con clave única) es la última barrera.

### ¿Por qué `autoCommit: false` en el consumer?

Con `autoCommit: true`, Kafka confirma el mensaje al recibirlo. Si el processor muere durante el procesamiento, el mensaje se pierde. Con commit manual, el mensaje solo se confirma cuando el procesamiento termina (éxito o DLQ).

### ¿Por qué guardar en DB antes de publicar a Kafka?

Si Kafka falla después de guardar, hay un registro PENDING en DB que puede ser reprocesado. Si se publica primero y luego falla el save, hay un evento en Kafka sin registro en DB — inconsistencia imposible de resolver sin inspección manual.

### ¿Por qué `idempotent: true` en el productor?

Previene duplicados de mensajes en caso de retries de red. Kafka puede recibir el mismo mensaje dos veces si hay un timeout de confirmación — con `idempotent: true`, solo lo escribe una vez.
