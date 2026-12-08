/**
 * Pedidos360 API Gateway (API Manager) — Cloudflare Workers
 * DSY1107 Desarrollo Cloud Native I · EFT
 * Valida el JWT de Microsoft Entra ID (firma RS256, iss, aud, exp) y reenvía al backend.
 */

const RUTAS_PUBLICAS = [
  { metodo: "GET", path: /^\/api\/status\/?$/ },
  { metodo: "GET", path: /^\/api\/config\/frontend\/?$/ },
  { metodo: "GET", path: /^\/gateway\/(health|routes)\/?$/ },
];

function tablaRutas(env) {
  return [
    { prefijo: "/api/admin/", backend: env.ADMIN_BACKEND_URL, servicio: "rabbit-admin-service" },
    { prefijo: "/api/", backend: env.PEDIDOS_BACKEND_URL, servicio: "pedidos-service" },
  ];
}

let cacheJwks = { claves: null, expira: 0 };

export default {
  async fetch(request, env, ctx) {
    const inicio = Date.now();
    const url = new URL(request.url);
    const origen = request.headers.get("Origin") || "";
    const cors = cabecerasCors(origen, env);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: cors });
    }

    if (url.pathname === "/" || url.pathname === "/gateway/health") {
      return json({ status: "UP", gateway: "pedidos360-gateway", idaas: "Microsoft Entra ID", validacionJwt: "RS256 + iss + aud + exp" }, 200, cors);
    }
    if (url.pathname === "/gateway/routes") {
      return json({
        rutas: tablaRutas(env).map((r) => ({ prefijo: r.prefijo + "*", servicio: r.servicio, configurado: Boolean(r.backend) })),
        publicas: ["GET /api/status", "GET /api/config/frontend", "GET /gateway/health", "GET /gateway/routes"],
        protegidas: "Todo lo demás bajo /api/** requiere Authorization: Bearer <JWT de Entra ID>",
      }, 200, cors);
    }

    const ruta = tablaRutas(env).find((r) => url.pathname.startsWith(r.prefijo));
    if (!ruta) {
      return json({ status: 404, error: "Not Found", message: "Ruta no expuesta por el API Manager" }, 404, cors);
    }
    if (!ruta.backend) {
      return json({ status: 503, error: "Service Unavailable", message: `Backend ${ruta.servicio} no configurado` }, 503, cors);
    }

    const esPublica = RUTAS_PUBLICAS.some((r) => r.metodo === request.method && r.path.test(url.pathname));
    let claims = null;
    if (!esPublica) {
      const auth = request.headers.get("Authorization") || "";
      const token = auth.startsWith("Bearer ") ? auth.slice(7).trim() : null;
      if (!token) {
        log(request, url, 401, inicio, "token ausente");
        return json({ status: 401, error: "Unauthorized", message: "API Manager: token ausente" }, 401, cors);
      }
      try {
        claims = await validarJwt(token, env);
      } catch (e) {
        log(request, url, 401, inicio, e.message);
        return json({ status: 401, error: "Unauthorized", message: "API Manager: token inválido (" + e.message + ")" }, 401, cors);
      }
    }

    const destino = ruta.backend.replace(/\/$/, "") + url.pathname + url.search;
    const headers = new Headers(request.headers);
    headers.delete("Origin");
    headers.delete("Host");
    headers.set("X-Forwarded-By", "pedidos360-gateway");
    if (claims) {
      headers.set("X-Gateway-User", claims.preferred_username || claims.email || claims.sub || "");
    }

    let respuestaBackend;
    try {
      respuestaBackend = await fetch(destino, {
        method: request.method,
        headers,
        body: ["GET", "HEAD"].includes(request.method) ? undefined : request.body,
        redirect: "manual",
      });
    } catch (e) {
      log(request, url, 502, inicio, "backend no responde");
      return json({ status: 502, error: "Bad Gateway", message: "El backend no respondió" }, 502, cors);
    }

    const respuesta = new Response(respuestaBackend.body, respuestaBackend);
    for (const [k, v] of Object.entries(cors)) respuesta.headers.set(k, v);
    respuesta.headers.set("X-Api-Manager", "pedidos360-gateway");
    log(request, url, respuestaBackend.status, inicio, claims ? "jwt ok: " + (claims.preferred_username || claims.sub) : "publica");
    return respuesta;
  },
};

async function validarJwt(token, env) {
  const partes = token.split(".");
  if (partes.length !== 3) throw new Error("formato");
  const header = JSON.parse(b64urlTexto(partes[0]));
  const payload = JSON.parse(b64urlTexto(partes[1]));
  if (header.alg !== "RS256") throw new Error("algoritmo no permitido");

  const jwk = await buscarClave(header.kid, env);
  const clave = await crypto.subtle.importKey("jwk", jwk, { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["verify"]);
  const firmaOk = await crypto.subtle.verify(
    "RSASSA-PKCS1-v1_5", clave, b64urlBytes(partes[2]),
    new TextEncoder().encode(partes[0] + "." + partes[1])
  );
  if (!firmaOk) throw new Error("firma");

  const issEsperado = `https://login.microsoftonline.com/${env.TENANT_ID}/v2.0`;
  if (payload.iss !== issEsperado) throw new Error("emisor");

  const audiencias = Array.isArray(payload.aud) ? payload.aud : [payload.aud];
  const validas = [env.AUDIENCE, `api://${env.AUDIENCE}`];
  if (!audiencias.some((a) => validas.includes(a))) throw new Error("audiencia");

  const ahora = Math.floor(Date.now() / 1000);
  if (payload.exp && ahora > payload.exp + 60) throw new Error("expirado");
  if (payload.nbf && ahora + 60 < payload.nbf) throw new Error("aun no valido");
  return payload;
}

async function buscarClave(kid, env) {
  const ahora = Date.now();
  if (!cacheJwks.claves || ahora > cacheJwks.expira || !cacheJwks.claves.find((k) => k.kid === kid)) {
    const r = await fetch(`https://login.microsoftonline.com/${env.TENANT_ID}/discovery/v2.0/keys`);
    if (!r.ok) throw new Error("jwks no disponible");
    cacheJwks = { claves: (await r.json()).keys, expira: ahora + 60 * 60 * 1000 };
  }
  const k = cacheJwks.claves.find((c) => c.kid === kid);
  if (!k) throw new Error("kid desconocido");
  return { kty: k.kty, n: k.n, e: k.e, alg: "RS256", ext: true };
}

function b64urlTexto(s) { return new TextDecoder().decode(b64urlBytes(s)); }

function b64urlBytes(s) {
  s = s.replace(/-/g, "+").replace(/_/g, "/");
  while (s.length % 4) s += "=";
  const bin = atob(s);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

function cabecerasCors(origen, env) {
  const permitidos = (env.ALLOWED_ORIGINS || "").split(",").map((s) => s.trim()).filter(Boolean);
  const permitido = permitidos.includes("*") || permitidos.includes(origen) ? origen || "*" : permitidos[0] || "";
  return {
    "Access-Control-Allow-Origin": permitido,
    "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS",
    "Access-Control-Allow-Headers": "Authorization, Content-Type",
    "Access-Control-Max-Age": "600",
    "Vary": "Origin",
  };
}

function json(obj, status, cors) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", ...cors },
  });
}

function log(request, url, status, inicio, detalle) {
  console.log(JSON.stringify({ gateway: "pedidos360", metodo: request.method, ruta: url.pathname, status, ms: Date.now() - inicio, detalle }));
}
