# HTTP API

Default port 3000. JSON body cap 1 MB. Unknown GET paths return `apps/web/index.html`.

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/events?t&k` | join token `k` | SSE. Replay via `Last-Event-ID` |
| GET | `/health` | — | Liveness: uptime, tournaments, connections, last save, Redis state |
| GET | `/api/stats` | — | Process counters |
| GET | `/api/list` | — | Active tournaments `{tid,name}[]` |
| GET | `/api/archive` | — | Archive list |
| GET | `/api/archive/:id` | — | One snapshot |
| GET | `/api/t/:tid?k` | join token `k` | Snapshot `{cfg,rounds}` (fallback when SSE is late) |
| DELETE | `/api/archive/:id` | host or admin password in body | Delete archive |
| POST | `/api/archive/:id/claim` | host or admin password | Confirm host for that archive |
| POST | `/api/archive/:id/restore` | host or admin password | Make it active again |
| POST | `/api/create` | body: player + host passwords, `cfg` | Create. Passwords at least 3 chars and different |
| POST | `/api/join` | `tid` + password | `{token}` or `{token,host}` |
| POST | `/api/admin` | `ADMIN_PASSWORD` | List, or enter one `tid` as host |
| POST | `/api/t/:tid/cfg` | `X-Token` + `X-Host` | Replace config |
| POST | `/api/t/:tid/round` | `X-Token` | Append a hand. `d` must hold finite numbers, else 400. Optional `nonce`: a repeat returns the stored hand (`dup:true`). If the previous hand at the same table has the same main player and game and is under 1 minute old, the points are updated (`merged:1`) instead of adding a second hand; the old values stay in `merged` |
| POST | `/api/t/:tid/round/:id` | `X-Token` + `X-Host` | Replace that hand's deltas |
| DELETE | `/api/t/:tid/round/:id` | `X-Token` | Delete a hand |
| POST | `/api/t/:tid/order` | `X-Token` | Table order and dealer |
| POST | `/api/t/:tid/archive` | `X-Token` + `X-Host` | Snapshot, then remove active |
| DELETE | `/api/t/:tid` | `X-Token` + `X-Host` | Delete active, no archive |

SSE `data` types: `full` (`cfg`, `rounds`), `cfg`, `add`, `upd`, `del`, `gone`.

Archived snapshots keep the tournament's join and host tokens, so devices that were already joined keep working after a restore. Those tokens are stripped from `GET /api/archive/:id`.

Join and admin: 8 wrong passwords in a row per IP per 10 minutes, then HTTP 429 for further wrong attempts. The password itself is always checked first, so the correct password gets in even after other people's typos. A correct password resets the join counter. Admin password compare uses `timingSafeEqual` on hashes.
