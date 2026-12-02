// Offline verification: node --test tests/test_pi_contract.mjs (Node >= 22.13).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { stripTypeScriptTypes } from 'node:module';
import { readFile, writeFile, mkdtemp, rm, stat } from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';

const sourceUrl = new URL('../.pi/extensions/qwen-asr.ts', import.meta.url);
const original = await readFile(sourceUrl, 'utf8');
const adapted = stripTypeScriptTypes(original)
  .replace('import { Type } from "@sinclair/typebox";', 'const Type = new Proxy({}, { get: (_, method) => (...args) => ({ method, args }) });')
  .replaceAll('import.meta.url', JSON.stringify(sourceUrl.href))
  + '\nexport { parseAsrJson, segmentsToSrt, runBatch, defaultOptions, parseCommandArgs, buildOutputPaths };';

const extension = await import(`data:text/javascript;base64,${Buffer.from(adapted).toString('base64')}`);
const cases = JSON.parse(await readFile(new URL('./fixtures/asr_cases.json', import.meta.url), 'utf8'));

for (const fixture of cases) {
  test(`shared contract: ${fixture.name}`, () => {
    if (fixture.error) assert.throws(() => extension.parseAsrJson(fixture.payload), /protocol error/i);
    else {
      const actual = extension.parseAsrJson(fixture.payload);
      assert.equal(actual.text, fixture.text);
      assert.deepEqual(actual.segments, fixture.segments);
    }
  });
}

const opts = (inputPath, extra = {}) => ({
  inputPath,
  baseUrl: 'http://asr.invalid',
  includeWords: false,
  mode: 'sync',
  concurrency: 3,
  overwrite: false,
  recursive: true,
  saveJson: false,
  keepRemoteTask: false,
  asyncDurationSec: 150,
  asyncSizeMb: 3,
  pollIntervalMs: 1,
  taskTimeoutMs: 10000,
  headers: {},
  ...extra,
});
const transcript = { text: 'hello', segments: [{ start: 0, end: 1, text: 'hello' }] };
const jsonResp = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

async function sandbox(fn) {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'pi-asr-contract-'));
  const originalFetch = globalThis.fetch;
  try {
    await fn(dir);
  } finally {
    globalThis.fetch = originalFetch;
    await rm(dir, { recursive: true, force: true });
  }
}

test('sync write, skip existing without marker, and overwrite rebuild', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'lecture.part1.wav');
  await writeFile(input, 'audio');
  let requests = 0;
  globalThis.fetch = async () => { requests++; return jsonResp(transcript); };

  const first = await extension.runBatch(opts(input, { saveJson: true }), dir);
  assert.equal(first[0].status, 'done');
  assert.equal(await readFile(path.join(dir, 'lecture.part1.txt'), 'utf8'), 'hello\n');
  assert.match(await readFile(path.join(dir, 'lecture.part1.srt'), 'utf8'), /00:00:00,000 --> 00:00:01,000/);

  // Existing files are skipped cleanly with zero HTTP calls (works even when written by Python CLI)
  const skipped = await extension.runBatch(opts(input, { saveJson: true }), dir);
  assert.equal(skipped[0].status, 'skipped');
  assert.equal(requests, 1);

  const rebuilt = await extension.runBatch(opts(input, { overwrite: true }), dir);
  assert.equal(rebuilt[0].status, 'done');
  assert.equal(requests, 2);
}));

test('modal URLs auto-route to sync and async falls back on 503 ASYNC_TASKS_DISABLED', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'big.wav');
  await writeFile(input, Buffer.alloc(10));
  const seenUrls = [];
  globalThis.fetch = async (url) => {
    seenUrls.push(String(url));
    if (String(url).endsWith('/v1/asr/tasks')) {
      return jsonResp({ detail: { code: 'ASYNC_TASKS_DISABLED' } }, 503);
    }
    return jsonResp(transcript);
  };

  // Auto mode + .modal.run hits /v1/asr/transcribe directly
  const modalOut = await extension.runBatch(
    opts(input, { mode: 'auto', baseUrl: 'https://demo.modal.run', modalKey: 'mk', modalSecret: 'ms', overwrite: true }),
    dir,
  );
  assert.equal(modalOut[0].status, 'done');
  assert.equal(seenUrls.length, 1);
  assert.match(seenUrls[0], /\/v1\/asr\/transcribe$/);

  // Forced async falling back to sync when server disables async tasks
  seenUrls.length = 0;
  const fallbackOut = await extension.runBatch(opts(input, { mode: 'async', overwrite: true }), dir);
  assert.equal(fallbackOut[0].status, 'done');
  assert.deepEqual(seenUrls.map((u) => new URL(u).pathname), ['/v1/asr/tasks', '/v1/asr/transcribe']);
}));

test('async mode builds SRT locally, deletes remote task, and skips /subtitle fetch', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  const calls = [];
  globalThis.fetch = async (url, init = {}) => {
    calls.push(`${init.method ?? 'GET'} ${new URL(String(url)).pathname}`);
    if (init.method === 'POST') return jsonResp({ task_id: 'task/1' });
    if (init.method === 'DELETE') return new Response(null, { status: 204 });
    return jsonResp({ status: 'completed', result: transcript });
  };
  const out = await extension.runBatch(opts(input, { mode: 'async' }), dir);
  assert.equal(out[0].status, 'done');
  assert.deepEqual(calls, ['POST /v1/asr/tasks', 'GET /v1/asr/tasks/task%2F1', 'DELETE /v1/asr/tasks/task%2F1']);
  assert.equal(await readFile(path.join(dir, 'clip.srt'), 'utf8'), '1\n00:00:00,000 --> 00:00:01,000\nhello\n');
}));

test('target collisions and pre-aborted signals fail before HTTP', async () => sandbox(async (dir) => {
  await writeFile(path.join(dir, 'clip.wav'), 'a');
  await writeFile(path.join(dir, 'clip.mp3'), 'b');
  let requests = 0;
  globalThis.fetch = async () => { requests++; return jsonResp(transcript); };

  const collided = await extension.runBatch(opts(dir), dir);
  assert.ok(collided.every((r) => r.status === 'failed' && /冲突/.test(r.error)));
  assert.equal(requests, 0);

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(extension.runBatch(opts(path.join(dir, 'clip.wav')), dir, undefined, controller.signal), /abort|中断/i);
}));

test('buildOutputPaths strips only known media extensions and preserves dotted titles', () => {
  const dir = path.join(os.tmpdir(), 'pi-asr-dots');
  const p1 = extension.buildOutputPaths(
    path.join(dir, '2021-05-24 - 【主义主义】致分哲小将2.0——标题 [BV19h411Y7bv_p1].mp3'),
    dir,
  );
  assert.equal(
    path.basename(p1.txt),
    '2021-05-24 - 【主义主义】致分哲小将2.0——标题 [BV19h411Y7bv_p1].txt',
  );
  const noExt = extension.buildOutputPaths(
    path.join(dir, '2021-05-24 - 【主义主义】致分哲小将2.0——标题 [BV19h411Y7bv_p1]'),
    dir,
  );
  assert.equal(
    path.basename(noExt.txt),
    '2021-05-24 - 【主义主义】致分哲小将2.0——标题 [BV19h411Y7bv_p1].txt',
  );
});
