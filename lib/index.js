// dsh-key-pool — desktop host half.
//
// The headless dispatch lane can rotate keys by choosing one slot before a
// one-shot process starts. Desktop is different: it is long-lived and may hold
// many sessions, so this plugin pins one pool slot to each session and rotates
// that assignment only when the slot fails or when a new session arrives.
//
// Two shipped extension points are enough:
//   * llm/stream                 — select/pin the slot and observe terminal failures
//   * llm-pi-ai/request-headers  — place the selected key on that exact request
//
// The plugin delegates selection and cooldown bookkeeping to the bundled
// key-pool.py helper so the durable cursor, inter-process locking, cooldown
// TTLs, and state-file format live in one small implementation.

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
	const assignments = new Map();

	function warn(message) {
		try {
			ctx.logger?.warn?.(`key-pool: ${message}`);
		} catch {
			// Logging must never break model traffic.
		}
	}

	if (!settings.provider) warn('no provider configured; plugin is inactive');

	function keyOf(provider, model, sessionId) {
		return [provider ?? '', model ?? '', sessionId ?? ''].join('\n');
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

	function assignmentFor(provider, model, sessionId) {
		const key = keyOf(provider, model, sessionId);
		let slot = assignments.get(key);
		if (slot === undefined) {
			slot = pickSlot();
			if (slot === undefined) return { key, slot: undefined };
			assignments.set(key, slot);
		}
		return { key, slot };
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
							assignments.delete(selection.key);
						}
					}
					yield chunk;
				}
			} finally {
				// The selection is request-scoped only when no durable identity exists.
				if (selection.ephemeral) assignments.delete(selection.key);
			}
		})();
	}

	ctx.on('llm/stream', function (options, next) {
		if (!settings.provider || options?.provider !== settings.provider) return next();
		const sessionId = typeof options.sessionId === 'string' && options.sessionId !== '' ? options.sessionId : undefined;
		// Anonymous calls are still pooled, but their assignment is removed after
		// the stream so one ad-hoc caller cannot pin a key forever.
		const effectiveSession = sessionId ?? 'anonymous';
		const selection = assignmentFor(options.provider, options.model, effectiveSession);
		selection.ephemeral = sessionId === undefined;
		return wrapStream(next(), selection);
	});

	ctx.on('llm-pi-ai/request-headers', function (request, headers, next) {
		const result = next();
		if (!settings.provider || request?.provider !== settings.provider) return result;
		const sessionId = typeof request.sessionId === 'string' && request.sessionId !== '' ? request.sessionId : undefined;
		// The stream listener normally creates this assignment immediately before
		// pi-ai reaches header preparation. If a caller reaches pi-ai without that
		// outer listener, create one here as a fail-closed-in-spirit fallback.
		const effectiveSession = sessionId ?? 'anonymous';
		const selection = assignmentFor(request.provider, request.model, effectiveSession);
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
