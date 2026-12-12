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

Archive snapshots also keep `_tok` and `_hk`, so a restore brings back the same devices (they are never exposed by the archive API).

`cfg` includes `name`, `players`, `tables` (`n`, `players`, `dl`), `round`, `total`, `limit`, `lp` (four placement points), `rules`, `tm` (timer), `out`, `showOut`, and `hist` (past seating).

## Client

One HTML file. `view` selects a render function. `localStorage` keeps `myT` (tokens), `tbl_<tid>` (chosen table), solo games, and claimed archive-host flags.

Standings and the Excel file are computed in the page from `cfg` and `rounds`. The server stores the hand deltas and broadcasts them.

## Persistence

- Disk: at once on every change (the file is small): write `<DATA_FILE>.tmp`, fsync, then rename. A hand the server has confirmed is on disk even if the process is killed or the power goes out. A failed write is retried every 2 seconds and logged.
- Redis: at most once per `REDIS_SAVE_MS` (3 seconds by default), body prefixed with `gz:`.
- Create, archive, delete, restore, and `cfg` changes reach Redis in about 1.5 seconds.
- A failed Redis write is retried every 5 minutes until the copies match.
- On boot the newer copy wins, compared by the `_saved` stamp; the other local file stays as `<DATA_FILE>.previous`.
- A data file that cannot be parsed is kept as `<DATA_FILE>.corrupt-<time>`; the server then starts from `<DATA_FILE>.previous` if it exists, otherwise empty.
- If the folder of `DATA_FILE` is missing it is created; if it still cannot be written (for example no disk is mounted on Render), the server uses `apps/server/data.json` and logs a warning, instead of failing every save.
- Upstash is optional: if it is slow or unreachable, the server starts from disk (4 second timeout).
- Shutdown (Ctrl+C, a closed console window on Windows, `SIGTERM`) flushes disk, then Redis.
- An uncaught exception or unhandled rejection is logged, the state is flushed, and the process keeps running.
- Everything the server prints is appended to `<DATA_FILE>.log`.
- Tournaments older than 10 days are archived on save.
