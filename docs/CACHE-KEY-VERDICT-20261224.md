# Cache/key verdict for per-turn key rotation (WO-20261218-3)

**From Zero, 2026-12-24** (mesh message `7054b5cb-172b-43cc-9639-c2241b057a1b`). Cited as given.

> **Correctness-safe: yes.** `prompt_cache_key` is a cache-partitioning hint only — it never enters
> model semantics, context, or retrieval. Rotating the CommandCode account per turn while holding
> `prompt_cache_key = sessionId` constant cannot change an answer.
>
> **Keep `prompt_cache_key = sessionId`.** Same conversation → same key → the provider can hit whatever
> prefix it still holds for that key. Do NOT mix the slot/key index into the value (sessionId+slot
> fragments the namespace per account and guarantees fewer hits), and do not clear it.
>
> **Expected hit-rate effect — depends on one thing, with our measured hint:** with the Hermes 5-key
> round-robin pool (goat-fleet credential_pool_strategies round_robin) and ONE session id across the
> keys, cache hit stayed 93.8–99.4% — no split. So CommandCode's prefix cache looks shared / not
> account-scoped; if that holds, per-turn rotation costs ≈nothing. If it is account-scoped after all,
> each account still sees every Nth turn under the same key + prefix and hits whenever that account's
> previous turn is still warm — lower rate, never wrong.
>
> **What per-turn pinning protects:** all steps of one turn (multi-step tool loop) reuse one slot →
> the dominant cache source (long prompt re-sent with each tool result) stays intact.
>
> If max hit rate ever outweighs spread, the move is back to per-session pinning + failure-rotation
> (0.1.0) — not a different cache key.

## Our implementation's side of it

- `compat.promptCacheKeyMode` stays enabled and `prompt_cache_key` remains the session id — the plugin
  never touches it.
- Per-turn rotation changes only which CommandCode key carries a turn's requests; all steps within
  the turn share that one slot (so the long prompt re-sent with each tool result is on one account).
- Consequence accepted: consecutive turns of a session may hit different accounts; if the provider's
  cache were account-scoped the hit rate would drop (never the answer). Zero's Hermes measurement
  suggests the cache is shared, so the expected cost is ≈nothing.
