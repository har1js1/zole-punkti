# Architecture

```
┌──────────────────┐   JSON + SSE    ┌────────────────────┐
│ apps/web         │◄───────────────►│ apps/server        │
│ index.html       │                 │ server.js          │
└──────────────────┘                 └─────────┬──────────┘
                                               │
                                    data.json  │  optional Upstash
                                    (debounced)│  key zole2, gzip
```

`pnpm` is the workspace tool. It does not compile the app. `@zole/server` starts Node. `@zole/web` is the static page.

## State

One JSON document:

- `ts` — active tournaments keyed by `tid`
- `arch` — finished snapshots

Each tournament stores `pw` and `hpw` (sha256 of `tid` plus the password), `tok` (player), `hk` (host), `cfg`, and `rounds`.

`cfg` includes `name`, `players`, `tables` (`n`, `players`, `dl`), `round`, `total`, `limit`, `lp` (four placement points), `rules`, `tm` (timer), `out`, `showOut`, and `hist` (past seating).

## Client

One HTML file. `view` selects a render function. `localStorage` keeps `myT` (tokens), `tbl_<tid>` (chosen table), solo games, and claimed archive-host flags.

Standings and the Excel file are computed in the page from `cfg` and `rounds`. The server stores the hand deltas and broadcasts them.

## Persistence

- Disk: about 1.5 seconds after a change, write temp file, then rename.
- Redis: at most once per `REDIS_SAVE_MS` (15 seconds), body prefixed with `gz:`.
- Shutdown flushes disk, then Redis.
- Tournaments older than 10 days are dropped on save.
