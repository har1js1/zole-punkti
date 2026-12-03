# zole-punkti

Zoles punktu skaitīšana turnīram vai vienai partijai. Viena Node programma pasniedz lapu un API. Punkti starp telefoniem, planšetēm un TV atjauninās uzreiz.

## Palaišana

```bash
pnpm install
pnpm dev
```

Atver adreses, ko programma izdrukā (tas pats Wi-Fi). Uz šī datora: http://localhost:3000

Bez pnpm:

```bash
node apps/server/server.js
```

## Kas ir mapēs

| Mape | Saturs |
|------|--------|
| `apps/server` | `server.js` — turnīri, SSE, `data.json`, pēc izvēles Upstash |
| `apps/web` | `index.html` — visa saskarne |
| `docs` | Produkts, izkārtojums, API |

Vide: `.env.example`. Adminam vajag `ADMIN_PASSWORD`. Dati pēc noklusējuma ir `apps/server/data.json` (netiek commitoti).

Aģentiem: [AGENTS.md](AGENTS.md).
