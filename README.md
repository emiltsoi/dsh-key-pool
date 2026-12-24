# dsh-key-pool

Desktop-scoped, round-robin API-key pooling for [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) (`dsh`).

`dsh-key-pool` is a host-only plugin for long-lived desktop sessions. It selects one key slot from a local credential file once per **turn**, keeps that slot for every model call inside the turn, writes the key only into the matching request's `Authorization` header, and cools a slot after provider-side failures. Key values are never printed or logged by the plugin or helper.

## What it does

- durable round-robin selection across named environment slots;
- **per-turn** round-robin: one pick per turn; every model call/step in the turn shares that turn's slot;
- failure-class cooldowns for rate-limit, credit/quota, auth, and provider errors;
- atomic state-file updates guarded by `flock()`;
- shared selection state when multiple local processes use the same state file;
- secret values stay in the credential file and host process memory.

Current routing behavior is **per turn**, not per model request. A turn (one user message and its whole
multi-step tool loop) takes the next slot round-robin from the durable cursor; every `llm/stream` and
`llm-pi-ai/request-headers` call inside that turn reuses the same slot. The next turn in the same
session takes the next slot — no restart needed to rotate. See "Per-turn rotation" below.

## Requirements

- DeepSeek Harness 0.2.x;
- Python 3 available as `python3`, or another interpreter path configured in `python`;
- a desktop or web profile whose model route uses the pi-ai adapter;
- one local credential file containing two or more API-key slots.

## Install

From GitHub:

```sh
dsh plugin --profile <profile> add github:emiltsoi/dsh-key-pool
```

For a desktop installation managed by the desktop application, prefer the application's plugin installation flow when available. Restart the profile after installation.

## Credential file

Create a credential file outside version control, for example `~/.dsh/key-pool.env`:

```sh
KEY_POOL_API_KEY_1=replace-with-key-1
KEY_POOL_API_KEY_2=replace-with-key-2
KEY_POOL_API_KEY_3=replace-with-key-3
```

Restrict its permissions:

```sh
chmod 600 ~/.dsh/key-pool.env
```

Only variable names are used for rotation. Values are read by the host plugin when it prepares a request. The helper never emits a key value, prefix, or length.

## Configure

The plugin is inactive until `provider` is set to the pi-ai route id that should receive pooled authorization. Add or update this entry in the profile's `cordis.patch.yml`:

```yaml
- id: key-pool
  name: dsh-key-pool
  config:
    provider: your-route-id
    envFile: /absolute/path/to/key-pool.env
    stateFile: /absolute/path/to/key-pool-state.json
    slotPrefix: KEY_POOL_API_KEY_
```

`provider` is the route id in the Harness model configuration, not necessarily a company or product name. The target route normally should **not** also configure a static key reference; this plugin writes the selected key into the request header instead.

### Configuration fields

| field | default | meaning |
| --- | --- | --- |
| `provider` | none | pi-ai route id to intercept; required |
| `envFile` | `~/.dsh/key-pool.env` | credential file containing key slots |
| `stateFile` | `~/.dsh/key-pool-state.json` | durable round-robin/cooldown state |
| `slotPrefix` | `KEY_POOL_API_KEY_` | discovers slot names with this prefix, in file order |
| `poolHelper` | bundled `scripts/key-pool.py` | helper used for locked pick/cooldown operations |
| `python` | `python3` | Python executable used for the helper |
| `pickTimeoutMs` | `5000` | timeout for one pick operation |
| `cooldownTimeoutMs` | `5000` | timeout for one cooldown operation |

An explicit ordered slot list can be supplied to the helper with `DSH_KEY_POOL_SLOTS`; the discovery prefix can be overridden with `DSH_KEY_POOL_SLOT_PREFIX`. Normally the plugin passes its configured prefix directly.

## Per-turn rotation

- **Turn boundary**: the plugin subscribes to `session/event` and remembers the open `turn` number per
  session (`turn/start` sets it, `turn/end` clears it). The assignment key is
  `provider + model + sessionId + turn` — provider and model still scope the assignment, the turn
  number makes it per-turn instead of per-session.
- **One pick per turn**: the first `llm/stream` (or `llm-pi-ai/request-headers`) call of a turn calls
  the helper's `pick` once and stores the slot; every later call in the same turn — multi-step tool
  loops included — reads that same assignment. The durable `seq` increments once per pick.
- **Failure**: an `error` finish classifies the failure (`RATE` 60 s, `CREDIT` 900 s, `AUTH` 3600 s,
  `PROVIDER` 120 s), applies the cooldown to that slot, and drops the turn's assignment so the next
  pick (same turn or next turn) skips the cooled slot. Caller-side aborts/refusals do not cool a slot
  and leave the turn's assignment in place.
- **Cleanup**: `turn/end` (and a new `turn/start` that replaces an unfinished one) drops the turn's
  assignment; nothing leaks across turns.
- **Anonymous** calls (no `sessionId`) are ephemeral: they still draw the next slot from the pool,
  and the assignment is removed when that stream ends (it is not pinned beyond the request).
- **Prompt cache note**: with `compat.promptCacheKeyMode` the prompt cache key is the session id.
  Swapping API keys per turn means each turn may hit a different account's prompt cache; the cache
  key still identifies the conversation, but cache warmth is per key/account. This is the trade for
  even pool usage. **Zero's cache/key verdict (2026-12-24):** correctness-safe; keep
  `prompt_cache_key = sessionId` (do not mix the slot index in, do not clear it); Hermes's 5-key
  round-robin measured 93.8–99.4% hit with one session id across keys (no split); per-turn pinning
  protects the dominant cache source. See `docs/CACHE-KEY-VERDICT-20261224.md`.

## Testing

```sh
node test/key-pool.test.mjs
```

Uses the real bundled `scripts/key-pool.py` helper against a temporary credential file (five fake
slots) through a fake plugin context: per-turn round robin, multi-step same-slot, provider+model
scoping, failure/cooldown/drop, abort/refusal no-cool, anonymous ephemeral, turn-boundary hygiene.
Set `KEY_POOL_TEST_PYTHON` if `python3` is not on PATH.

## Pool state and cooldowns

Selection state is JSON, atomically replaced and protected by a separate lock file. The cursor is a monotonic sequence number rather than wall-clock time, so simultaneous picks cannot tie and accidentally reuse the same ordering position.

Cooldown classes:

| class | cooldown |
| --- | ---: |
| `RATE` | 60 seconds |
| `CREDIT` | 900 seconds |
| `AUTH` | 3600 seconds |
| `PROVIDER` | 120 seconds |

Caller-side aborts are recorded as aborts but do not cool a key: stopping local work is not evidence that the credential is bad.

Inspect state without printing key material:

```sh
python3 scripts/key-pool.py status \
  --env-file /absolute/path/to/key-pool.env \
  --state /absolute/path/to/key-pool-state.json
```

## Security notes

- Do not commit real credential files.
- Do not put real key values in profile YAML, shell history, logs, or issue reports.
- Slot names are not secret, but key values are.
- The helper prints slot names only; it never prints key values.
- The plugin intentionally avoids logging authorization headers or key material.

## Limitations

- Rotation is **per turn**: a multi-step tool loop within one turn uses one slot; the next turn takes
  the next slot. Rotation is not per individual model request inside a turn (by design).
- No mid-stream failover after partial output has been produced.
- No settings UI; configuration is YAML-only.
- The helper uses `fcntl.flock()` on POSIX hosts and a one-byte `msvcrt` lock on Windows; Windows shared reads degrade to exclusive locks.

## License

MIT. See [LICENSE](LICENSE).
