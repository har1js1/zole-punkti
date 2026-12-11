# Zole punkti — Agent Guide

Real-time tournament and hand scoring for **Zole** (Latvian card game). Read this before changing code. The running product is this repository. Behavior of scoring, tournaments, and the live page stays as implemented unless a task explicitly changes it.

## What this app is

A **mobile-first**, **Latvian-language** scoreboard. It does not play cards. One Node process serves the page and the API.

- Players open the home screen, join an active tournament with a **player or host password**, pick a table, and enter hand points. Other devices on that tournament see the change through **SSE**.
- A **host (rīkotājs)** creates the tournament (separate host password), sets rounds, seating, the timer, exports Excel, archives the tournament, or deletes it.
- **Admin** (`ADMIN_PASSWORD`) lists active tournaments and can enter any of them as host.
- **Vēsture** stores finished tournaments. Results can be opened without a password. Restore and delete need the host password or the admin password.
- **Šajā ierīcē** is local-only solo scoring (including a two-player student mode). It lives in `localStorage` and is not sent to the server.
- When a round timer hits zero, the table can still add one more result, and a forgotten hand can still be entered.

## Repository layout

```
zole-punkti/
  apps/
    server/     # server.js — HTTP, SSE, JSON file, optional Upstash
    web/        # index.html — the whole UI (views, scoring, Excel export)
  docs/         # Product, layout, API
  .cursor/rules/
  package.json  # pnpm workspace root
  pnpm-workspace.yaml
```

There is no separate frontend build. `apps/server/server.js` serves `apps/web/index.html` for every normal GET.

## Golden rules

1. **Keep the current behavior.** Do not replace this app with another stack, and do not change API paths, SSE event shapes, or password checks unless the task says so.
2. **Server is source of truth** for tournaments. Hand deltas are stored as sent; standings (lielie / mazie punkti) are computed in the page from `cfg` and `rounds`.
3. **Latvian UI.** User-facing strings stay Latvian. Code comments and these docs stay English.
4. **One page.** New screens are views inside `apps/web/index.html` (`go(view)`), not new HTML files, unless a task asks to split the file.
5. **No secrets in git.** Passwords, Upstash tokens, and `data.json` stay out of commits. See `.env.example`.
6. **Small diffs.** Match the existing style in the file you touch.

## Views

| View | Role |
|------|------|
| `home` | Join an active tournament, create one, open history, admin, local solo |
| `tmenu` | After join: table, leaderboard, host, statistics |
| `table` | Enter and review hands at the chosen table |
| `tv` | Leaderboard, per round, per table; fullscreen |
| `host` | Rounds, seating, timer, Excel, archive, delete |
| `stats` | Sortable statistics and chart |
| `admin` | All active tournaments when `ADMIN_PASSWORD` is set |
| `hist*` | Archived tournament, read-only, plus host restore/delete |
| `solo` | Points on this device only |

## Real-time

1. Join stores `{ token, host?, name }` in `localStorage` key `myT`.
2. `EventSource` uses `/events?t=&k=`. The first payload is a `full` snapshot, or a replay from `Last-Event-ID` (about 300 messages).
3. Mutations use `fetch` with `X-Token`. Host-only mutations also send `X-Host`.
4. Event types: `full`, `cfg`, `add`, `upd`, `del`, `gone`.

## Commands

```bash
pnpm install
pnpm dev          # http://localhost:3000
pnpm start
```

Hosts that only run `node` can use `node apps/server/server.js` (same process).

## Environment

| Variable | Purpose |
|----------|---------|
| `PORT` | HTTP port (default 3000) |
| `DATA_FILE` | JSON state path (default `apps/server/data.json`) |
| `ADMIN_PASSWORD` | Unlocks the Admin screen |
| `UPSTASH_REDIS_REST_URL` | Optional Redis REST URL |
| `UPSTASH_REDIS_REST_TOKEN` | Optional Redis token |
| `REDIS_SAVE_MS` | Minimum gap between Redis writes (default 15000) |

Every change is written to disk at once (temp file, fsync, rename; a failed write is retried every 2 s and logged). Everything the server prints is also appended to `<DATA_FILE>.log`. Redis writes are gzip payloads under the key `zole2`. Join and admin attempts are rate-limited (8 wrong passwords in a row per IP per 10 minutes; the password itself is always checked first, so a correct password is never locked out). A hand POST carries a content-derived `nonce`; a repeat returns the stored hand instead of adding another. API responses are `no-store`; the page has an ETag and answers 304. An unexpected error is logged and the server keeps running.

## When stuck

- Wrong points or seating? The math is in `apps/web/index.html` (`stand`, `layout`, `calcStats`). Domain notes: [docs/02-architecture.md](docs/02-architecture.md).
- A device is out of date? SSE and the `X-Token` / `X-Host` headers. API table: [docs/03-api.md](docs/03-api.md).
- Deploy cannot find the page? The HTML file is `apps/web/index.html`, not the repo root.
