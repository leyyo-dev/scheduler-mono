# Later phases

Postponed on 2026-11-06 while designing (see `design.md`).

## Later

- [10][low] **Hooks: `request` of a transport** (2026-11-08, `design.md` sections 7 and 8): the
  commands come only through `consume`; `request` is not used (no command needs an answer back
  yet).

## From the notes (user, 2026-11-17)

- [14][mid] **Overlapping polls of the run feed**: `http/src/run-feed.ts` near 236 starts a poll
  while one is running (no in-flight guard), and the SSE streams have no cap (audit 3, C5, R2).
  The background run chains got their final catch 2026-11-18.

## Docs out of date (user, 2026-11-17)

Found while writing `docs/use-cases.md`; the code is right, the docs follow it.

- [15][mid] The "Hooks" section of `workspaces/broker/README.md` has a sentence that does not parse.
- [16][mid] `docs/design.md` still says "draft ... no code yet"; every package is built.
