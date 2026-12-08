# Pedidos360 API Gateway (`pedidos360-gateway`)

API Manager / API Gateway desplegado en **Cloudflare Workers** (`https://pedidos360-gateway.renemarambiog.workers.dev`) para la plataforma **Pedidos360** (DSY1107 Desarrollo Cloud Native I · EFT).

## ¿Qué hace el gateway?

Actúa como punto de entrada único en el borde (edge) frente a los microservicios Spring Boot expuestos mediante **Cloudflare Tunnel**:

1. **Enrutamiento unificado**: centraliza las llamadas del frontend SPA (`API_BASE_URL`) y redirige según el prefijo de la ruta hacia `pedidos-service` o `rabbit-admin-service`.
2. **Validación de JWT en el borde**: verifica los tokens emitidos por **Microsoft Entra ID** antes de reenviar la petición al backend, rechazando con `401 Unauthorized` cualquier petición protegida sin token o con token inválido.
3. **Gestión centralizada de CORS**: responde automáticamente los preflight `OPTIONS` e inyecta las cabeceras CORS en todas las respuestas.
4. **Propagación de identidad y trazabilidad**: elimina `Origin` y `Host` del origen, añade `X-Forwarded-By: pedidos360-gateway` y `X-Gateway-User` (con `preferred_username`, `email` o `sub`), y marca la respuesta con `X-Api-Manager: pedidos360-gateway`.
5. **Logging estructurado**: registra cada petición en formato JSON con método, ruta, código HTTP, latencia en milisegundos y resultado de validación.

---

## Tabla de rutas

| Prefijo / Endpoint | Destino / Acción | Autenticación | Descripción |
|---|---|---|---|
| `/api/admin/*` | `rabbit-admin-service` (`ADMIN_BACKEND_URL`) | JWT requerido | Administración y monitoreo de colas, exchanges y bindings de RabbitMQ. |
| `/api/*` | `pedidos-service` (`PEDIDOS_BACKEND_URL`) | JWT requerido (salvo rutas públicas) | Creación/consulta de pedidos, eventos Kafka, timeline, métricas y `/api/me`. |
| `GET /` o `GET /gateway/health` | Respuesta directa del Worker | Pública | Estado del API Manager (`status: "UP"`, proveedor IDaaS y esquema de validación). |
| `GET /gateway/routes` | Respuesta directa del Worker | Pública | Inspección de rutas configuradas, rutas públicas y estado de backends. |

Cualquier ruta fuera de los prefijos declarados responde `404 Not Found`; si el backend correspondiente no tiene URL configurada, responde `503 Service Unavailable`; y si el backend no responde, devuelve `502 Bad Gateway`.

---

## Rutas públicas

Las siguientes rutas permiten el paso **sin** cabecera `Authorization: Bearer <token>`:

- `GET /api/status` — Estado general del backend y clústeres de mensajería.
- `GET /api/config/frontend` — Configuración OIDC pública que consume `oidc-client-ts` al iniciar el frontend.
- `GET /gateway/health` (y `GET /`) — Health check del gateway en Cloudflare Workers.
- `GET /gateway/routes` — Listado declarativo de rutas del gateway.
- `OPTIONS *` — Peticiones preflight CORS (`204 No Content`).

Todas las demás rutas bajo `/api/**` exigen un JWT válido en `Authorization: Bearer <JWT>`.

---

## Validación de JWT (Microsoft Entra ID)

La función `validarJwt` en `worker.js` implementa verificación criptográfica y de claims con Web Crypto API:

1. **Estructura y algoritmo**: divide el token en 3 partes (`header.payload.signature`) y exige `header.alg === "RS256"`.
2. **Firma `RS256` con JWKS**:
   - Obtiene las claves públicas desde `https://login.microsoftonline.com/${env.TENANT_ID}/discovery/v2.0/keys`.
   - Mantiene las claves en caché en memoria (`cacheJwks`) por **1 hora** (`60 * 60 * 1000 ms`) y refresca automáticamente si llega un `kid` nuevo.
   - Importa la clave JWK y verifica la firma con `RSASSA-PKCS1-v1_5` y `SHA-256`.
3. **Emisor (`iss`)**: comprueba coincidencia exacta con `https://login.microsoftonline.com/${env.TENANT_ID}/v2.0`.
4. **Audiencia (`aud`)**: valida que el claim `aud` (string o arreglo) incluya `env.AUDIENCE` o `api://${env.AUDIENCE}`.
5. **Vigencia temporal (`exp` y `nbf`)**: rechaza tokens expirados o aún no válidos considerando un margen (*clock skew*) de **60 segundos**.

---

## CORS

La función `cabecerasCors` lee la variable `ALLOWED_ORIGINS` (lista separada por comas):

- Si incluye `*` o coincide con el header `Origin` entrante, devuelve ese origen en `Access-Control-Allow-Origin` (de lo contrario usa el primer origen configurado).
- Habilita los métodos `GET, POST, PUT, PATCH, DELETE, OPTIONS`.
- Permite las cabeceras `Authorization, Content-Type`.
- Configura `Access-Control-Max-Age: 600` y `Vary: Origin`.
- Las peticiones `OPTIONS` responden directamente `204 No Content` desde el Worker sin llegar al backend.

---

## Logs

Cada petición procesada registra una línea JSON estructurada mediante `console.log` (visible en **Cloudflare Dashboard → Workers & Pages → Logs / Real-time Logs** o `npx wrangler tail`):

```json
{
  "gateway": "pedidos360",
  "metodo": "GET",
  "ruta": "/api/pedidos",
  "status": 200,
  "ms": 42,
  "detalle": "jwt ok: usuario@dominio.cl"
}
```

Posibles valores en `detalle`:
- `"publica"`: ruta pública sin validación JWT.
- `"jwt ok: <usuario>"`: token válido y petición reenviada.
- `"token ausente"` o mensaje de error de `validarJwt`: rechazo con `401`.
- `"backend no responde"`: fallo de red hacia el túnel con respuesta `502`.

---

## Variables de entorno (`wrangler.toml`)

El archivo `wrangler.toml` define la sección `[vars]` con valores de ejemplo (sin credenciales ni URLs reales de túneles):

| Variable | Descripción |
|---|---|
| `TENANT_ID` | ID del tenant (Directory ID) de Microsoft Entra ID. |
| `AUDIENCE` | Application (client) ID esperado en el claim `aud` del JWT. |
| `PEDIDOS_BACKEND_URL` | URL HTTPS del túnel hacia `pedidos-service` (`:8080`). |
| `ADMIN_BACKEND_URL` | URL HTTPS del túnel hacia `rabbit-admin-service` (`:8081`). |
| `ALLOWED_ORIGINS` | Orígenes CORS permitidos separados por coma (frontend desplegado y `http://localhost:8080`). |

---

## Cómo desplegarlo

### Opción 1: CLI con Wrangler

1. Autenticarse en Cloudflare (una vez):
   ```bash
   npx wrangler login
   ```
2. Configurar las URLs reales de los túneles y los IDs de Entra ID (en Cloudflare Dashboard o en `wrangler.toml` localmente sin subir valores sensibles).
3. Desplegar desde la carpeta `api-gateway/`:
   ```bash
   cd api-gateway
   npx wrangler deploy
   ```
4. Verificar despliegue:
   ```bash
   curl -i https://pedidos360-gateway.renemarambiog.workers.dev/gateway/health
   curl -i https://pedidos360-gateway.renemarambiog.workers.dev/gateway/routes
   ```

### Opción 2: Dashboard de Cloudflare

1. Ingresar a **Cloudflare Dashboard → Workers & Pages → Create → Create Worker** (o abrir el Worker existente `pedidos360-gateway`).
2. Pegar el contenido de `worker.js` en el editor y guardar/desplegar (**Deploy**).
3. En **Settings → Variables and Secrets**, definir `TENANT_ID`, `AUDIENCE`, `PEDIDOS_BACKEND_URL`, `ADMIN_BACKEND_URL` y `ALLOWED_ORIGINS`.
