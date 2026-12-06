# dsh-key-pool

Desktop-scoped, round-robin API-key pooling for [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) (`dsh`).

`dsh-key-pool` is a host-only plugin for long-lived desktop sessions. It selects one key slot from a local credential file, pins that slot to an interactive session, writes the key only into the matching request's `Authorization` header, and cools a slot after provider-side failures. Key values are never printed or logged by the plugin or helper.

## What it does

- durable round-robin selection across named environment slots;
- per-desktop-session key pinning;
- failure-class cooldowns for rate-limit, credit/quota, auth, and provider errors;
- atomic state-file updates guarded by `flock()`;
- shared selection state when multiple local processes use the same state file;
- secret values stay in the credential file and host process memory.

Current routing behavior is **per session**, not per model request. A session keeps its selected slot until the slot fails or the session ends. Rotation happens when a new session starts or when a replacement slot is needed. The plugin does not currently fail over in the middle of a partially streamed response.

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

- Desktop sessions pin a key per session; rotation is not yet per model request.
- No mid-stream failover after partial output has been produced.
- No settings UI; configuration is YAML-only.
- The helper uses `fcntl.flock()` on POSIX hosts and a one-byte `msvcrt` lock on Windows; Windows shared reads degrade to exclusive locks.

## License

MIT. See [LICENSE](LICENSE).
