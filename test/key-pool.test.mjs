// test/key-pool.test.mjs — WO-20261218-3: dsh-key-pool per-turn slot swap.
//
// Drives lib/index.js through a fake plugin ctx (llm/stream, llm-pi-ai/request-headers,
// session/event) against the REAL bundled scripts/key-pool.py helper and a temp credential file
// with five slots. No real key material, no network, no host needed.
//
// Run: node test/key-pool.test.mjs
import { spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

import { apply, classifyFailure } from '../lib/index.js';

const HERE = dirname(fileURLToPath(import.meta.url));
const HELPER = join(HERE, '..', 'scripts', 'key-pool.py');

function findPython() {
	const candidates = [
		process.env.KEY_POOL_TEST_PYTHON,
		process.env.DSH_PYTHON,
		'python3',
		'python',
		'C:/Users/tsoiy/AppData/Local/Programs/DeepSeek Harness/resources/runtime/primary-runtime/dependencies/python/python.exe',
	].filter(Boolean);
	for (const c of candidates) {
		try {
			const r = spawnSync(c, ['--version'], { encoding: 'utf8' });
			if (r.status === 0 && /Python 3/.test(`${r.stdout}${r.stderr}`)) return c;
		} catch { /* next */ }
	}
	return null;
}
const PY = findPython();
if (!PY) {
	console.error('key-pool.test: no Python 3 found; set KEY_POOL_TEST_PYTHON');
	process.exit(2);
}

let pass = 0;
let fail = 0;
function check(name, cond, detail = '') {
	if (cond) { pass += 1; console.log(`  ok   ${name}`); }
	else { fail += 1; console.log(`  FAIL ${name}${detail ? ' — ' + detail : ''}`); }
}

const SLOTS = [1, 2, 3, 4, 5].map((i) => `KEY_POOL_API_KEY_${i}`);
const SECRET_TO_SLOT = Object.fromEntries(SLOTS.map((s, i) => [`secret-${i + 1}`, s]));

function harness(provider = 'commandcode') {
	const dir = mkdtempSync(join(tmpdir(), 'key-pool-test-'));
	const envFile = join(dir, 'pool.env');
	writeFileSync(envFile, SLOTS.map((s, i) => `${s}=secret-${i + 1}`).join('\n') + '\n');
	const stateFile = join(dir, 'state.json');
	const handlers = {};
	const logs = [];
	const ctx = {
		on(event, fn) { handlers[event] = fn; return () => {}; },
		logger: { warn: (m) => logs.push(String(m)) },
	};
	apply(ctx, {
		provider,
		envFile,
		stateFile,
		python: PY,
		poolHelper: HELPER,
		slotPrefix: 'KEY_POOL_API_KEY_',
	});
	const state = () => (existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, 'utf8')) : { seq: 0, slots: {} });
	const seq = () => Number(state().seq ?? 0);
	const ev = (sid, event) => handlers['session/event']({ header: { id: sid } }, event);
	const startTurn = (sid, turn) => ev(sid, { type: 'turn/start', data: { turn } });
	const endTurn = (sid, turn) => ev(sid, { type: 'turn/end', data: { turn } });
	async function streamOnce({ provider: p = 'commandcode', model = 'cc-model', sessionId } = {}, chunks) {
		const next = () => (async function* () {
			for (const c of chunks ?? [{ type: 'finish', reason: { kind: 'stop' } }]) yield c;
		})();
		const it = handlers['llm/stream']({ provider: p, model, sessionId }, next);
		const got = [];
		for await (const c of it) got.push(c);
		return got;
	}
	function authFor({ provider: p = 'commandcode', model = 'cc-model', sessionId } = {}) {
		const h = handlers['llm-pi-ai/request-headers']({ provider: p, model, sessionId }, new Map(), () => new Map());
		const v = h.get('authorization');
		return v ? v.replace(/^Bearer /, '') : null;
	}
	const slotOf = (secret) => SECRET_TO_SLOT[secret] ?? null;
	return { dir, stateFile, handlers, logs, state, seq, startTurn, endTurn, streamOnce, authFor, slotOf, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

console.log('D1 — consecutive new turns take the next slot round-robin (one host process, no restart)');
{
	const h = harness();
	const got = [];
	for (let turn = 1; turn <= 5; turn += 1) {
		h.startTurn('s1', turn);
		await h.streamOnce({ sessionId: 's1' });
		got.push(h.slotOf(h.authFor({ sessionId: 's1' })));
		h.endTurn('s1', turn);
	}
	check('turns 1..5 pick KEY_POOL_API_KEY_1..5 in order', got.join(',') === SLOTS.join(','), got.join(','));
	check('state seq increments once per turn (5)', h.seq() === 5, String(h.seq()));
	check('last_picked is slot 5', h.state().last_picked === 'KEY_POOL_API_KEY_5', String(h.state().last_picked));
	// keep going: wraps around to slot 1
	h.startTurn('s1', 6);
	await h.streamOnce({ sessionId: 's1' });
	check('turn 6 wraps to KEY_POOL_API_KEY_1', h.slotOf(h.authFor({ sessionId: 's1' })) === 'KEY_POOL_API_KEY_1');
	check('seq is 6', h.seq() === 6, String(h.seq()));
	h.endTurn('s1', 6);
	h.cleanup();
}

console.log('D2 — all model calls/steps within one turn reuse that turn\'s slot (per turn, not per request)');
{
	const h = harness();
	h.startTurn('s1', 1);
	const slots = [];
	for (let step = 0; step < 3; step += 1) {
		await h.streamOnce({ sessionId: 's1' }); // one llm/stream per step
		slots.push(h.slotOf(h.authFor({ sessionId: 's1' }))); // request-headers for that step
	}
	check('3 steps in turn 1 all use KEY_POOL_API_KEY_1', slots.every((s) => s === 'KEY_POOL_API_KEY_1'), slots.join(','));
	check('exactly one pick for the whole turn (seq 1)', h.seq() === 1, String(h.seq()));
	h.endTurn('s1', 1);
	// next turn reuses the mechanism, next slot
	h.startTurn('s1', 2);
	await h.streamOnce({ sessionId: 's1' });
	await h.streamOnce({ sessionId: 's1' });
	check('turn 2 (2 steps) uses slot 2 for both, seq 2', h.slotOf(h.authFor({ sessionId: 's1' })) === 'KEY_POOL_API_KEY_2' && h.seq() === 2, String(h.seq()));
	h.endTurn('s1', 2);
	h.cleanup();
}

console.log('D3 — provider+model scoping unchanged');
{
	const h = harness();
	// other provider: passes through untouched, no pick, no header
	h.startTurn('s1', 1);
	await h.streamOnce({ provider: 'other', sessionId: 's1' });
	check('another provider is not pooled (no pick, no auth header)', h.seq() === 0 && h.authFor({ provider: 'other', sessionId: 's1' }) === null, `seq=${h.seq()}`);
	h.endTurn('s1', 1);

	// model is still part of the assignment scope: a new model starts its own keyed assignment
	h.startTurn('s1', 1);
	await h.streamOnce({ model: 'model-A', sessionId: 's1' });
	const a = h.slotOf(h.authFor({ model: 'model-A', sessionId: 's1' }));
	h.endTurn('s1', 1);
	h.startTurn('s1', 2);
	await h.streamOnce({ model: 'model-B', sessionId: 's1' });
	const b = h.slotOf(h.authFor({ model: 'model-B', sessionId: 's1' }));
	check('a different model gets its own scoped assignment (next slot)', a === 'KEY_POOL_API_KEY_1' && b === 'KEY_POOL_API_KEY_2', `${a},${b}`);
	// same model, next turn: next slot in the same model's rotation
	h.endTurn('s1', 2);
	h.startTurn('s1', 3);
	await h.streamOnce({ model: 'model-B', sessionId: 's1' });
	const b2 = h.slotOf(h.authFor({ model: 'model-B', sessionId: 's1' }));
	check('the model-B rotation advances on its next turn', b2 === 'KEY_POOL_API_KEY_3', String(b2));
	h.endTurn('s1', 3);
	h.cleanup();
}

console.log('D4 — failure path: error finish -> cooldown class + drop the turn slot; aborts/refusals do not cool');
{
	const h = harness();
	h.startTurn('s1', 1);
	await h.streamOnce({ sessionId: 's1' }, [{ type: 'finish', reason: { kind: 'error', failure: { code: 'RATE_LIMIT' } } }]);
	const st = h.state();
	const s1 = st.slots.KEY_POOL_API_KEY_1 ?? {};
	check('RATE_LIMIT finish cools slot 1 with RATE', Number(s1.disabled_until) > Math.floor(Date.now() / 1000) && s1.last_reason === 'RATE', JSON.stringify({ until: s1.disabled_until, reason: s1.last_reason }));
	await h.streamOnce({ sessionId: 's1' });
	const after = h.slotOf(h.authFor({ sessionId: 's1' }));
	check('the next pick in the same turn skips the cooled slot -> KEY_POOL_API_KEY_2', after === 'KEY_POOL_API_KEY_2', String(after));
	check('the error dropped the turn slot and the next call re-picked (seq 2)', h.seq() === 2, String(h.seq()));
	h.endTurn('s1', 1);
	h.startTurn('s1', 2);
	await h.streamOnce({ sessionId: 's1' });
	const nxt = h.slotOf(h.authFor({ sessionId: 's1' }));
	check('the following turn continues round-robin -> KEY_POOL_API_KEY_3', nxt === 'KEY_POOL_API_KEY_3', String(nxt));
	h.endTurn('s1', 2);
	h.cleanup();
}
{
	const h = harness();
	h.startTurn('s1', 1);
	await h.streamOnce({ sessionId: 's1' }, [{ type: 'finish', reason: { kind: 'aborted' } }]);
	const s1 = h.state().slots.KEY_POOL_API_KEY_1 ?? {};
	check('an aborted finish does NOT cool slot 1', !s1.disabled_until || Number(s1.disabled_until) <= Math.floor(Date.now() / 1000), String(s1.disabled_until));
	check('and the turn keeps its slot (no re-pick -> seq still 1)', h.seq() === 1, String(h.seq()));
	check('the same turn still resolves to slot 1', h.slotOf(h.authFor({ sessionId: 's1' })) === 'KEY_POOL_API_KEY_1');
	h.endTurn('s1', 1);
	h.cleanup();
}
{
	const h = harness();
	h.startTurn('s1', 1);
	await h.streamOnce({ sessionId: 's1' }, [{ type: 'finish', reason: { kind: 'refused' } }]);
	const s1 = h.state().slots.KEY_POOL_API_KEY_1 ?? {};
	check('a refused finish does NOT cool slot 1 either', !s1.disabled_until || Number(s1.disabled_until) <= Math.floor(Date.now() / 1000));
	check('seq unchanged (1) after refusal', h.seq() === 1, String(h.seq()));
	h.endTurn('s1', 1);
	h.cleanup();
}
{
	// classifyFailure classes (the cooldown map itself lives in key-pool.py)
	check('classifyFailure: 429 -> RATE', classifyFailure({ status: 429 }) === 'RATE');
	check('classifyFailure: 402 -> CREDIT', classifyFailure({ status: 402 }) === 'CREDIT');
	check('classifyFailure: 401 -> AUTH', classifyFailure({ status: 401 }) === 'AUTH');
	check('classifyFailure: 503 -> PROVIDER', classifyFailure({ status: 503 }) === 'PROVIDER');
	check('classifyFailure: transport/timeout -> PROVIDER', classifyFailure({ code: 'LLM_STREAM_IDLE_TIMEOUT' }) === 'PROVIDER' && classifyFailure({ code: 'TRANSPORT' }) === 'PROVIDER');
	check('classifyFailure: abort-like object -> undefined (no cool)', classifyFailure({ kind: 'aborted' }) === undefined && classifyFailure(undefined) === undefined);
}

console.log('D5 — anonymous calls are ephemeral (still pooled, not pinned)');
{
	const h = harness();
	const next = () => (async function* () { yield { type: 'finish', reason: { kind: 'stop' } }; })();
	const it1 = h.handlers['llm/stream']({ provider: 'commandcode', model: 'cc-model' }, next);
	const mid1 = h.slotOf(h.authFor({ sessionId: undefined })); // headers while anon stream is in flight -> same turn slot
	for await (const _ of it1) { /* drain */ }
	const it2 = h.handlers['llm/stream']({ provider: 'commandcode', model: 'cc-model' }, next);
	const mid2 = h.slotOf(h.authFor({ sessionId: undefined }));
	for await (const _ of it2) { /* drain */ }
	check('two anonymous calls took different slots (ephemeral assignment removed)', mid1 === 'KEY_POOL_API_KEY_1' && mid2 === 'KEY_POOL_API_KEY_2', `${mid1},${mid2}`);
	check('anonymous calls still increment seq per call (2)', h.seq() === 2, String(h.seq()));
	h.cleanup();
}

console.log('turn boundary hygiene');
{
	const h = harness();
	h.startTurn('s1', 1);
	await h.streamOnce({ sessionId: 's1' });
	const first = h.slotOf(h.authFor({ sessionId: 's1' }));
	// a new turn/start without a turn/end must replace the old assignment (no leak, new pick)
	h.startTurn('s1', 2);
	await h.streamOnce({ sessionId: 's1' });
	const second = h.slotOf(h.authFor({ sessionId: 's1' }));
	check('turn/start replaces a leftover assignment -> next slot', first === 'KEY_POOL_API_KEY_1' && second === 'KEY_POOL_API_KEY_2' && h.seq() === 2, `${first},${second},${h.seq()}`);
	h.endTurn('s1', 2);
	// another session's turn 1 is independent: gets the next global pick (not slot 1 again)
	h.startTurn('s2', 1);
	await h.streamOnce({ sessionId: 's2' });
	check('a second session gets its own turn assignment (next slot)', h.slotOf(h.authFor({ sessionId: 's2' })) === 'KEY_POOL_API_KEY_3');
	h.endTurn('s2', 1);
	h.cleanup();
}

console.log('D6 — README documents per-turn rotation (old per-session-pin contradiction removed)');
{
	const readme = readFileSync(join(HERE, '..', 'README.md'), 'utf8');
	check('README says per-turn rotation', /per[- ]turn/i.test(readme));
	check('README no longer claims "Desktop sessions pin a key per session; rotation is not yet per model request"', !/Desktop sessions pin a key per session; rotation is not yet per model request/.test(readme));
	check('README documents one pick per turn / all calls in a turn share the slot', /one pick per turn|once per turn/i.test(readme) && /share/i.test(readme));
}

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
