# GD Level Downloader

Página web para buscar, previsualizar y descargar niveles de **Geometry Dash** en formato `.gmd` / `.gdlvl`.

- `index.html` — la interfaz web (frontend).
- `server.js` — servidor Node.js sin dependencias. Sirve `index.html` y hace de puente con los servidores de GD (`boomlings.com`) a través de `/api/*` (caché, créditos por IP, cola de usuarios).

La página llama a `/api/search`, `/api/download`, `/api/preview`, etc. con rutas relativas, así que **funciona cuando la sirve `server.js`** (no la abras como archivo suelto ni la subas a GitHub Pages: necesita el servidor).

## Ejecutar en local

Requisitos: Node.js 18 o superior.

```bash
npm start
```

Abre http://localhost:3000

## Variables de entorno (opcionales)

| Variable | Por defecto | Uso |
|---|---|---|
| `PORT` | `3000` | Puerto de escucha |
| `TRUST_PROXY` | `0` | Nº de proxies inversos delante (nginx, Caddy, Render, Railway…) para ver la IP real |
| `TRUST_CF` | — | `1` si estás detrás de Cloudflare (usa `CF-Connecting-IP`) |

## Publicarlo en internet

Cualquier hosting que ejecute Node sirve (Render, Railway, Fly.io, un VPS…):

- **Build command:** *(ninguno)*
- **Start command:** `npm start`
- Variable `TRUST_PROXY=1` si el hosting pone un proxy delante (Render y Railway lo hacen).

El hosting tiene que poder conectarse a `https://www.boomlings.com`.
