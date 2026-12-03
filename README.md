# GD Level Downloader

Página web para buscar, previsualizar y descargar niveles de **Geometry Dash** en formato `.gmd` / `.gdlvl`.

- `index.html`: la interfaz web.
- `server.js`: servidor Node.js sin dependencias. Sirve `index.html` y habla con los servidores de GD (`boomlings.com`) por `/api/*`, con caché, créditos por IP y cola de usuarios.

> La página **necesita `server.js` funcionando**: no vale abrir el HTML suelto ni GitHub Pages (el navegador no puede hablar directamente con los servidores de GD).

---

## Opción 1: publicarla gratis en Render (recomendado)

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/pi250/gd-level-downloader)

1. Pulsa el botón de arriba e inicia sesión en Render **con tu cuenta de GitHub**.
2. Render lee `render.yaml` y lo configura todo solo (plan **Free**, `npm start`, `TRUST_PROXY=1`).
3. Pulsa **Apply / Deploy** y espera 1-2 minutos.
4. Te da una dirección tipo `https://gd-level-downloader.onrender.com`: esa es tu web.

Cosas del plan gratis:
- Si nadie entra en 15 minutos, el servidor se duerme. La siguiente visita tarda unos 30-60 s en cargar y después va normal.
- Al dormirse se borra la caché (no pasa nada, se vuelve a llenar).
- Cada vez que subas cambios a GitHub, Render la actualiza solo.

Si al buscar niveles sale siempre *"Geometry Dash is not answering properly"*, es que los servidores de GD están bloqueando la IP de Render. En ese caso usa la opción 2.

---

## Opción 2: desde tu propio PC, gratis y sin cuenta

Tu PC hace de servidor y Cloudflare te da una dirección pública gratis. Solo funciona mientras el PC esté encendido.

1. Instala [Node.js](https://nodejs.org) (versión LTS).
2. Descarga `cloudflared`: https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/
3. En la carpeta del proyecto abre una terminal y arranca el servidor:
   ```bash
   TRUST_CF=1 npm start
   ```
   En Windows (PowerShell): `$env:TRUST_CF=1; npm start`
4. En **otra** terminal:
   ```bash
   cloudflared tunnel --url http://localhost:3000
   ```
5. Te saldrá una dirección `https://algo-algo.trycloudflare.com`. Pásasela a quien quieras.

La dirección cambia cada vez que lo vuelves a lanzar.

---

## Solo para probar en local

```bash
npm start
```
Abre http://localhost:3000

## Variables de entorno (opcionales)

| Variable | Por defecto | Uso |
|---|---|---|
| `PORT` | `3000` | Puerto de escucha (Render lo pone solo) |
| `TRUST_PROXY` | `0` | Nº de proxies delante (Render: `1`) para ver la IP real de cada usuario |
| `TRUST_CF` | — | `1` si las visitas llegan por Cloudflare (opción 2) |
