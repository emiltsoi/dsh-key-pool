// dsh-key-pool — desktop host half.
//
// Rotation is PER TURN (WO-20261218-3). The headless dispatch lane rotates keys by choosing one
// slot before a one-shot process starts. Desktop is long-lived and may hold many sessions, so this
// plugin picks the next pool slot once per TURN and keeps it for every model call inside that turn:
//
//   * llm/stream                 — select the turn's slot (one pick per turn) and observe terminal failures
//   * llm-pi-ai/request-headers  — place the turn's selected key on that exact request
//   * session/event              — turn/start / turn/end: the turn boundary that opens and closes
//                                  the per-turn assignment (a turn is identified by session + turn)
//
// One pick per turn — not per request. All steps of a multi-step tool loop in one turn share the
// turn's slot. The next turn (turn/start with a new turn number) picks the next slot round-robin
// across the slots in the durable state file. A failure finish drops the turn's slot and cools it
// by failure class, so the next pick within that turn (or the next turn) skips a cooled slot.
// Caller-side aborts/refusals do not cool a slot. Anonymous calls (no sessionId) are ephemeral:
// they still draw from the pool but their assignment is removed after the stream.
//
// The plugin delegates selection and cooldown bookkeeping to the bundled key-pool.py helper so the
// durable cursor, inter-process locking, cooldown TTLs, and state-file format live in one small
// implementation.

import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const name = 'dsh-key-pool';

const HOME = homedir();
const PLUGIN_DIR = dirname(fileURLToPath(import.meta.url));
const DEFAULTS = {
	provider: undefined,
	envFile: join(HOME, '.dsh', 'key-pool.env'),
	stateFile: join(HOME, '.dsh', 'key-pool-state.json'),
	poolHelper: join(PLUGIN_DIR, '..', 'scripts', 'key-pool.py'),
	python: 'python3',
	slotPrefix: 'KEY_POOL_API_KEY_',
	pickTimeoutMs: 5000,
	cooldownTimeoutMs: 5000,
};

function readKeyValues(envFile) {
	let text;
	try {
		text = readFileSync(envFile, 'utf8');
	} catch {
		return new Map();
	}
	const values = new Map();
	for (const line of text.split(/\r?\n/)) {
		const match = /^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$/.exec(line);
		if (!match) continue;
		let value = match[2].trim();
		if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) {
			value = value.slice(1, -1);
		}
		values.set(match[1], value);
	}
	return values;
}

function runPoolHelper(settings, args, timeoutMs) {
	return execFileSync(settings.python, [settings.poolHelper, ...args], {
		encoding: 'utf8',
		timeout: timeoutMs,
		windowsHide: true,
		maxBuffer: 1024 * 1024,
	});
}

export function classifyFailure(failure) {
	if (!failure || typeof failure !== 'object') return undefined;
	const code = String(failure.code ?? '').toUpperCase();
	const status = Number(failure.status ?? 0);
	const message = String(failure.message ?? '').toLowerCase();
	if (code === 'RATE_LIMIT' || status === 429 || /rate limit|too many requests/.test(message)) return 'RATE';
	if (code === 'QUOTA' || code === 'QUOTA_EXCEEDED' || code === 'ACCOUNT_QUOTA' || status === 402 || /insufficient|credit|balance|quota/.test(message)) return 'CREDIT';
	if (code === 'AUTH' || code === 'INVALID_CREDENTIAL' || code === 'MISSING_CREDENTIAL' || status === 401 || status === 403 || /unauthorized|invalid api key|authentication/.test(message)) return 'AUTH';
	if ((status >= 500 && status < 600) || code === 'SERVER' || code === 'TRANSPORT' || code === 'TIMEOUT' || code === 'LLM_STREAM_IDLE_TIMEOUT' || /provider|upstream|bad gateway|service unavailable/.test(message)) return 'PROVIDER';
	return undefined;
}

export function apply(ctx, config = {}) {
	const settings = { ...DEFAULTS, ...(config ?? {}) };

	// Turn-scoped assignments: one slot per (provider, model, sessionId, turn).
	//   assignments : key -> slot  (key built by keyOf; one entry per live turn)
	//   turnBySession : sessionId -> the currently open turn number (from session/event turn/start)
	//   keysBySession : sessionId -> Set of assignment keys for that session's open turn
	//   (cleaned on turn/end and when a new turn/start replaces an old one)
	const assignments = new Map();
	const turnBySession = new Map();
	const keysBySession = new Map();

	function warn(message) {
		try {
			ctx.logger?.warn?.(`key-pool: ${message}`);
		} catch {
			// Logging must never break model traffic.
		}
	}

	if (!settings.provider) warn('no provider configured; plugin is inactive');

	function keyOf(provider, model, sessionId, turn) {
		return [provider ?? '', model ?? '', sessionId ?? '', turn === undefined || turn === null ? '' : String(turn)].join('\n');
	}

	function rememberKey(sessionId, key) {
		if (sessionId === undefined || sessionId === null) return;
		let set = keysBySession.get(sessionId);
		if (!set) {
			set = new Set();
			keysBySession.set(sessionId, set);
		}
		set.add(key);
	}

	function dropTurnKeys(sessionId) {
		const set = keysBySession.get(sessionId);
		if (!set) return;
		for (const key of set) assignments.delete(key);
		keysBySession.delete(sessionId);
	}

	function pickSlot() {
		try {
			const args = [
				'pick',
				'--env-file', settings.envFile,
				'--state', settings.stateFile,
			];
			if (settings.slotPrefix) args.push('--prefix', settings.slotPrefix);
			const stdout = runPoolHelper(settings, args, settings.pickTimeoutMs);
			const slot = stdout.trim().split(/\s+/).pop();
			if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(slot ?? '')) return slot;
		} catch (error) {
			warn(`pool pick failed: ${error instanceof Error ? error.message : String(error)}`);
		}
		return undefined;
	}

	function coolSlot(slot, reason) {
		if (!slot || !reason) return;
		try {
			runPoolHelper(settings, [
				'cooldown',
				'--slot', slot,
				'--reason', reason,
				'--state', settings.stateFile,
			], settings.cooldownTimeoutMs);
		} catch (error) {
			warn(`pool cooldown failed for ${slot}: ${error instanceof Error ? error.message : String(error)}`);
		}
	}

	/**
	 * One selection per turn. `turn` is the open turn number for sessionId (undefined when the
	 * session has no open turn — e.g. an anonymous/ad-hoc call, or a helper call outside a turn).
	 * A session-bound turn assignment lives until turn/end (or until a failure drops it); an
	 * anonymous or turn-less assignment is ephemeral and removed when its stream ends.
	 */
	function assignmentFor(provider, model, sessionId, turn) {
		const key = keyOf(provider, model, sessionId, turn);
		let slot = assignments.get(key);
		if (slot === undefined) {
			slot = pickSlot();
			if (slot === undefined) return { key, slot: undefined, ephemeral: false };
			assignments.set(key, slot);
			rememberKey(sessionId, key);
		}
		const ephemeral = sessionId === undefined || sessionId === null || turn === undefined || turn === null;
		return { key, slot, ephemeral };
	}

	function secretFor(slot) {
		if (!slot) return undefined;
		const value = readKeyValues(settings.envFile).get(slot);
		return typeof value === 'string' && value.length > 0 ? value : undefined;
	}

	function wrapStream(stream, selection) {
		return (async function* () {
			let recorded = false;
			try {
				for await (const chunk of stream) {
					if (!recorded && chunk?.type === 'finish' && chunk.reason?.kind === 'error') {
						const reason = classifyFailure(chunk.reason.failure);
						if (reason !== undefined) {
							recorded = true;
							coolSlot(selection.slot, reason);
							// Drop the turn's slot so the next call in this turn (or the next turn) picks
							// afresh and skips the now-cooled slot. Aborts/refusals never reach here.
							assignments.delete(selection.key);
						}
					}
					yield chunk;
				}
			} finally {
				// Anonymous/turn-less selections are request-scoped; a real turn stays pinned until turn/end.
				if (selection.ephemeral) assignments.delete(selection.key);
			}
		})();
	}

	// ── turn boundary tracking ─────────────────────────────────────────────────────────────────
	// The harness emits turn/start (data.turn) and turn/end for every turn. That is the boundary
	// that makes "one pick per turn" possible: the same session's next turn gets the next slot.
	if (typeof ctx.on === 'function') {
		ctx.on('session/event', function (session, event) {
			try {
				const sid = session?.header?.id;
				if (typeof sid !== 'string' || sid === '') return;
				if (event?.type === 'turn/start') {
					// a new turn replaces any leftover assignment for the previous turn of this session
					dropTurnKeys(sid);
					const turn = event?.data?.turn;
					if (turn === undefined || turn === null) turnBySession.delete(sid);
					else turnBySession.set(sid, turn);
				} else if (event?.type === 'turn/end') {
					dropTurnKeys(sid);
					turnBySession.delete(sid);
				}
			} catch {
				// never fail a session event
			}
		});
	}

	ctx.on('llm/stream', function (options, next) {
		if (!settings.provider || options?.provider !== settings.provider) return next();
		const sessionId = typeof options.sessionId === 'string' && options.sessionId !== '' ? options.sessionId : undefined;
		const turn = sessionId !== undefined ? turnBySession.get(sessionId) : undefined;
		const selection = assignmentFor(options.provider, options.model, sessionId, turn);
		return wrapStream(next(), selection);
	});

	ctx.on('llm-pi-ai/request-headers', function (request, headers, next) {
		const result = next();
		if (!settings.provider || request?.provider !== settings.provider) return result;
		const sessionId = typeof request.sessionId === 'string' && request.sessionId !== '' ? request.sessionId : undefined;
		// The stream listener normally creates the turn's assignment just before pi-ai reaches
		// header preparation. If a caller reaches pi-ai without that outer listener, create/find
		// the same per-turn assignment here.
		const turn = sessionId !== undefined ? turnBySession.get(sessionId) : undefined;
		const selection = assignmentFor(request.provider, request.model, sessionId, turn);
		const secret = secretFor(selection.slot);
		if (secret !== undefined) {
			result.set('authorization', `Bearer ${secret}`);
		} else {
			warn(selection.slot === undefined
				? 'no pool slot was available; request will proceed without pooled authorization'
				: `${selection.slot} is absent or empty in the credential file; request will proceed without pooled authorization`);
		}
		return result;
	});
}
