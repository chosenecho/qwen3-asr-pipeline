// Offline verification: node --test tests/test_pi_contract.mjs (Node >= 22.13).
// Built-in TS stripping and a TypeBox registration stub avoid installing Pi dependencies.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { stripTypeScriptTypes } from 'node:module';
import { readFile, writeFile, mkdir, mkdtemp, rm, stat } from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import * as fs from 'node:fs/promises';

const sourceUrl = new URL('../.pi/extensions/qwen-asr.ts', import.meta.url);
const original = await readFile(sourceUrl, 'utf8');
const source = stripTypeScriptTypes(original)
  .replace('import { Type } from "@sinclair/typebox";', 'const Type = new Proxy({}, { get: (_, method) => (...args) => ({ method, args }) });')
  .replaceAll('import.meta.url', JSON.stringify(sourceUrl.href));
async function loadExtension(fsOverrides) {
  // Replace only the filesystem adapter: exercise runBatch and the real commit protocol.
  const key = `__piAsrFs${Math.random()}`;
  globalThis[key] = { ...fs, ...fsOverrides };
  const adapted = source.replace(/import \{ ([^}]+) \} from "node:fs\/promises";/,
    (_, names) => `const { ${names} } = globalThis[${JSON.stringify(key)}];`);
  try {
    return await import(`data:text/javascript;base64,${Buffer.from(adapted + '\nexport { parseAsrJson, segmentsToSrt, runBatch, defaultOptions, parseCommandArgs, buildOutputPaths, completionIdentity, hasValidCompletion };').toString('base64')}`);
  } finally { delete globalThis[key]; }
}
const extension = await loadExtension();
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

test('nested wrappers, strict timestamps and deterministic fallback', () => {
  assert.equal(extension.parseAsrJson({ result: { data: { output: { text: ' hello ' } } } }).text, 'hello');
  for (const payload of [{}, { segments: [] }, { segments: [{ start: 0, text: 'bad' }] }, { words: [{ start: '0', end: 1, word: 'bad' }] }, { status: 'failed', text: '' }]) {
    assert.throws(() => extension.parseAsrJson(payload), /protocol error/i);
  }
  assert.equal(extension.segmentsToSrt([], 'hello'), '1\n00:00:00,000 --> 00:00:05,000\nhello\n');
  assert.deepEqual(extension.parseAsrJson({ words: [{ start: 0, end: 0.5, word: 'Hello ' }, { start: 0.5, end: 1, word: 'world.' }] }).segments, [{ start: 0, end: 1, text: 'Hello world.' }]);
});

const opts = (inputPath, extra = {}) => ({
  inputPath, baseUrl: 'http://asr.invalid', includeWords: false, mode: 'sync', concurrency: 3,
  overwrite: false, recursive: true, saveJson: false, keepRemoteTask: false,
  asyncDurationSec: 150, asyncSizeMb: 3, pollIntervalMs: 1, taskTimeoutMs: 10000,
  ...extra,
});
const transcript = { text: 'hello', segments: [{ start: 0, end: 1, text: 'hello' }] };
const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
async function sandbox(fn) {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'pi-asr-contract-'));
  const originalFetch = globalThis.fetch;
  try { await fn(dir); } finally { globalThis.fetch = originalFetch; await rm(dir, { recursive: true, force: true }); }
}

// These tests execute sequentially because each replaces the process-local fetch transport.
test('marker commit, digest validation, JSON requirement, input/request identity and legacy files', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'lecture.part1.wav');
  await writeFile(input, 'audio');
  let requests = 0;
  globalThis.fetch = async () => { requests++; return json(transcript); };
  const options = opts(input);
  let result = await extension.runBatch(options, dir);
  assert.equal(result[0].status, 'done');
  const paths = extension.buildOutputPaths(input, dir);
  assert.equal(path.basename(paths.txt), 'lecture.part1.txt');
  const marker = JSON.parse(await readFile(paths.marker, 'utf8'));
  assert.equal(marker.schema_version, 1);
  assert.equal(marker.producer, 'pi');
  assert.match(marker.source_fingerprint, /^pi-source-v1:/);
  assert.equal(marker.files.txt.name, 'lecture.part1.txt');
  assert.equal(marker.files.txt.size, 6);
  assert.equal((await extension.runBatch(options, dir))[0].status, 'skipped');
  assert.equal(requests, 1);
  await writeFile(paths.marker, JSON.stringify({ ...marker, producer: 'python' }));
  assert.equal((await extension.runBatch(options, dir))[0].status, 'failed');
  await writeFile(paths.marker, JSON.stringify(marker));
  assert.equal((await extension.runBatch({ ...options, saveJson: true }, dir))[0].status, 'failed');
  assert.equal((await extension.runBatch({ ...options, language: 'zh' }, dir))[0].status, 'failed');
  await writeFile(paths.txt, 'tampered');
  assert.equal((await extension.runBatch(options, dir))[0].status, 'failed');
  assert.equal(requests, 1);
  result = await extension.runBatch({ ...options, overwrite: true, saveJson: true }, dir);
  assert.equal(result[0].status, 'done');
  assert.equal((await extension.runBatch({ ...options, saveJson: true }, dir))[0].status, 'skipped');
  await writeFile(input, 'changed audio');
  assert.equal((await extension.runBatch(options, dir))[0].status, 'failed');
  assert.equal(requests, 2);
  await rm(paths.marker);
  assert.match((await extension.runBatch(options, dir))[0].error, /--overwrite/);
  assert.equal(requests, 2);
}));

test('text-only sync response uses one inference POST and shared five-second fallback', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'plain.wav');
  await writeFile(input, 'audio');
  let requests = 0;
  globalThis.fetch = async () => { requests++; return json({ text: 'hello' }); };
  assert.equal((await extension.runBatch(opts(input), dir))[0].status, 'done');
  assert.equal(requests, 1);
  assert.equal(await readFile(path.join(dir, 'plain.srt'), 'utf8'), '1\n00:00:00,000 --> 00:00:05,000\nhello\n');
}));

test('explicit silence writes zero-byte artifacts and is skipped only with valid marker', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'silent.wav');
  await writeFile(input, 'audio');
  let requests = 0;
  globalThis.fetch = async () => { requests++; return json({ text: '' }); };
  assert.equal((await extension.runBatch(opts(input), dir))[0].status, 'done');
  assert.equal((await stat(path.join(dir, 'silent.txt'))).size, 0);
  assert.equal((await extension.runBatch(opts(input), dir))[0].status, 'skipped');
  assert.equal(requests, 1);
}));

test('all colliding output targets fail before HTTP requests', async () => sandbox(async (dir) => {
  await writeFile(path.join(dir, 'clip.wav'), 'one');
  await writeFile(path.join(dir, 'clip.mp3'), 'two');
  let requests = 0;
  globalThis.fetch = async () => { requests++; throw new Error('unexpected network'); };
  const result = await extension.runBatch(opts(dir), dir);
  assert.equal(result.length, 2);
  assert.ok(result.every((item) => item.status === 'failed' && /冲突/.test(item.error)));
  assert.equal(requests, 0);
}));

test('async cleanup occurs after verified local commit; keep-remote-task preserves task', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  const options = opts(input, { mode: 'async' });
  let deletes = 0;
  globalThis.fetch = async (url, init = {}) => {
    if (init.method === 'POST') return json({ data: { output: { task_id: 'task/1' } } });
    if (init.method === 'DELETE') {
      deletes++;
      assert.match(String(url), /task%2F1$/);
      assert.equal(await extension.hasValidCompletion(extension.buildOutputPaths(input, dir), await extension.completionIdentity(input, options), false), true);
      return new Response(null, { status: 204 });
    }
    if (String(url).includes('/subtitle?')) return new Response(null, { status: 404 });
    return json({ data: { output: { status: 'completed', result: transcript } } });
  };
  assert.equal((await extension.runBatch(options, dir))[0].status, 'done');
  assert.equal(deletes, 1);
  assert.equal((await extension.runBatch({ ...options, overwrite: true, keepRemoteTask: true }, dir))[0].status, 'done');
  assert.equal(deletes, 1);
}));

test('cleanup failure preserves successful local result and reports warning', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  globalThis.fetch = async (url, init = {}) => {
    if (init.method === 'POST') return json({ task_id: 'kept' });
    if (init.method === 'DELETE') return new Response(null, { status: 503 });
    if (String(url).includes('/subtitle?')) return new Response(null, { status: 404 });
    return json({ status: 'completed', result: transcript });
  };
  const options = opts(input, { mode: 'async' });
  const outcome = (await extension.runBatch(options, dir))[0];
  assert.equal(outcome.status, 'done');
  assert.match(outcome.warning, /503/);
  assert.equal((await extension.runBatch(options, dir))[0].status, 'skipped');
}));

test('partial local replacement leaves no marker and never deletes remote result', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  const paths = extension.buildOutputPaths(input, dir);
  await mkdir(paths.srt); // Staging succeeds; final SRT rename fails after the TXT replacement.
  let deletes = 0;
  globalThis.fetch = async (url, init = {}) => {
    if (init.method === 'DELETE') { deletes++; return new Response(null, { status: 204 }); }
    if (init.method === 'POST') return json({ task_id: 'retained' });
    if (String(url).includes('/subtitle?')) return new Response(null, { status: 404 });
    return json({ status: 'completed', result: transcript });
  };
  const result = await extension.runBatch(opts(input, { mode: 'async', overwrite: true }), dir);
  assert.equal(result[0].status, 'failed');
  assert.equal(deletes, 0);
  await assert.rejects(stat(paths.marker), { code: 'ENOENT' });
  assert.equal(await readFile(paths.txt, 'utf8'), 'hello\n');
}));

test('HTTP 200 failure JSON never replaces historical outputs or makes a second POST', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  const options = opts(input, { overwrite: true, saveJson: true });
  globalThis.fetch = async () => json(transcript);
  assert.equal((await extension.runBatch(options, dir))[0].status, 'done');
  const paths = extension.buildOutputPaths(input, dir);
  const before = await Promise.all(Object.values(paths).map((file) => readFile(file)));
  for (const fixture of cases.filter((item) => item.error)) {
    let posts = 0;
    globalThis.fetch = async (_, init) => { assert.equal(init.method, 'POST'); posts++; return json(fixture.payload); };
    const outcome = (await extension.runBatch(options, dir))[0];
    assert.equal(outcome.status, 'failed', fixture.name);
    assert.match(outcome.error, /protocol error/i);
    assert.equal(posts, 1);
    assert.deepEqual(await Promise.all(Object.values(paths).map((file) => readFile(file))), before);
  }
}));

test('failure response on a fresh input leaves no completion marker or output files', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  let posts = 0;
  globalThis.fetch = async () => { posts++; return json({ status: 'completed', result: { success: false, text: 'discard' } }); };
  assert.equal((await extension.runBatch(opts(input, { saveJson: true }), dir))[0].status, 'failed');
  assert.equal(posts, 1);
  for (const output of Object.values(extension.buildOutputPaths(input, dir))) await assert.rejects(stat(output), { code: 'ENOENT' });
}));

test('explicit single file accepts a non-audio suffix and cancellation at progress prevents HTTP', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'selected.bin');
  await writeFile(input, 'audio');
  globalThis.fetch = async () => json(transcript);
  assert.equal((await extension.runBatch(opts(input), dir))[0].status, 'done');
  const controller = new AbortController();
  let requests = 0;
  globalThis.fetch = async () => { requests++; throw new Error('unexpected HTTP'); };
  const outcomes = await extension.runBatch(opts(input, { overwrite: true }), dir, () => controller.abort(), controller.signal);
  assert.equal(outcomes[0].status, 'failed');
  assert.match(outcomes[0].error, /abort|中断/i);
  assert.equal(requests, 0);
}));

for (const stage of ['poll', 'subtitle-fetch', 'subtitle-body', 'subtitle-abort-error', 'identity']) {
  for (const keepRemoteTask of [false, true]) {
    test(`runBatch cancellation at ${stage}; keepRemoteTask=${keepRemoteTask}`, async () => sandbox(async (dir) => {
      const input = path.join(dir, 'a.wav');
      await writeFile(input, 'audio');
      await writeFile(path.join(dir, 'b.wav'), 'audio');
      const controller = new AbortController();
      const abort = () => { controller.abort(); throw new DOMException('Aborted', 'AbortError'); };
      let identities = 0;
      const subject = await loadExtension({
        realpath: async (...args) => {
          const result = await fs.realpath(...args);
          if (++identities === 2 && stage === 'identity') controller.abort();
          return result;
        },
      });
      let posts = 0;
      let deletes = 0;
      globalThis.fetch = async (url, init = {}) => {
        if (init.method === 'POST') { posts++; return json({ task_id: 'retained/1' }); }
        if (init.method === 'DELETE') { deletes++; return new Response(null, { status: 204 }); }
        if (String(url).includes('/subtitle?')) {
          if (stage === 'subtitle-fetch') abort();
          if (stage === 'subtitle-abort-error') throw new DOMException('Aborted', 'AbortError');
          if (stage === 'subtitle-body') return { ok: true, text: async () => abort() };
          return new Response(null, { status: 404 });
        }
        if (stage === 'poll') abort();
        return json({ status: 'completed', result: transcript });
      };
      const outcomes = await subject.runBatch(opts(dir, { mode: 'async', concurrency: 1, keepRemoteTask }), dir, undefined, controller.signal);
      assert.equal(outcomes.length, 1);
      assert.equal(outcomes[0].status, 'failed');
      assert.match(outcomes[0].error, /abort|中断/i);
      assert.match(outcomes[0].error, /retained\/1/);
      assert.equal(posts, 1);
      assert.equal(deletes, 0);
      for (const file of [input, path.join(dir, 'b.wav')]) {
        for (const output of Object.values(subject.buildOutputPaths(file, dir))) await assert.rejects(stat(output), { code: 'ENOENT' });
      }
    }));
  }
}

test('cancellation before runBatch and both execute layouts makes zero HTTP and no outputs', async () => sandbox(async (dir) => {
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  const controller = new AbortController();
  controller.abort();
  let requests = 0;
  globalThis.fetch = async () => { requests++; throw new Error('unexpected HTTP'); };
  await assert.rejects(extension.runBatch(opts(input), dir, undefined, controller.signal), /abort|中断/i);
  let tool;
  extension.default({ registerTool(value) { tool = value; }, registerCommand() {} });
  const params = { inputPath: input, mode: 'sync', baseUrl: 'http://asr.invalid' };
  await assert.rejects(tool.execute('id', params, controller.signal, () => {}, { cwd: dir }), /abort|中断/i);
  await assert.rejects(tool.execute('id', params, () => {}, { cwd: dir }, controller.signal), /abort|中断/i);
  assert.equal(requests, 0);
  for (const output of Object.values(extension.buildOutputPaths(input, dir))) await assert.rejects(stat(output), { code: 'ENOENT' });
}));

for (const failure of ['HTTP', 'transport', 'body']) {
  test(`ordinary subtitle ${failure} failure falls back and commits`, async () => sandbox(async (dir) => {
    const input = path.join(dir, 'clip.wav');
    await writeFile(input, 'audio');
    let deletes = 0;
    globalThis.fetch = async (url, init = {}) => {
      if (init.method === 'POST') return json({ task_id: 'fallback' });
      if (init.method === 'DELETE') { deletes++; return new Response(null, { status: 204 }); }
      if (String(url).includes('/subtitle?')) {
        if (failure === 'transport') throw new TypeError('network failed');
        if (failure === 'body') return { ok: true, text: async () => { throw new TypeError('body failed'); } };
        return new Response(null, { status: 503 });
      }
      return json({ status: 'completed', result: transcript });
    };
    assert.equal((await extension.runBatch(opts(input, { mode: 'async' }), dir))[0].status, 'done');
    assert.equal(await readFile(path.join(dir, 'clip.srt'), 'utf8'), '1\n00:00:00,000 --> 00:00:01,000\nhello\n');
    assert.equal(deletes, 1);
  }));
}

for (const [ioFailure, keepRemoteTask] of [[false, false], [false, true], [true, false], [true, true]]) {
  test(`cancel after commit starts preserves protocol; I/O failure=${ioFailure}; keepRemoteTask=${keepRemoteTask}`, async () => sandbox(async (dir) => {
    const input = path.join(dir, 'a.wav');
    await writeFile(input, 'audio');
    await writeFile(path.join(dir, 'b.wav'), 'audio');
    const controller = new AbortController();
    let cancelled = false;
    const subject = await loadExtension({
      writeFile: async (...args) => {
        if (!cancelled && String(args[0]).includes('.tmp-')) { cancelled = true; controller.abort(); }
        return fs.writeFile(...args);
      },
      rename: async (...args) => {
        if (ioFailure && String(args[1]).endsWith('.srt')) throw new Error('injected disk failure');
        return fs.rename(...args);
      },
    });
    let posts = 0;
    let deletes = 0;
    globalThis.fetch = async (url, init = {}) => {
      if (init.method === 'POST') { posts++; return json({ task_id: 'commit-task' }); }
      if (init.method === 'DELETE') { deletes++; throw new DOMException('Aborted', 'AbortError'); }
      if (String(url).includes('/subtitle?')) return new Response(null, { status: 404 });
      return json({ status: 'completed', result: transcript });
    };
    const options = opts(dir, { mode: 'async', concurrency: 1, saveJson: true, keepRemoteTask });
    const outcomes = await subject.runBatch(options, dir, undefined, controller.signal);
    assert.equal(cancelled, true);
    assert.equal(outcomes.length, 1);
    assert.equal(outcomes[0].status, ioFailure ? 'failed' : 'done');
    const paths = subject.buildOutputPaths(input, dir);
    if (ioFailure) {
      assert.match(outcomes[0].error, /injected disk failure/);
      await assert.rejects(stat(paths.marker), { code: 'ENOENT' });
      assert.equal(deletes, 0);
    } else {
      assert.equal(await subject.hasValidCompletion(paths, await subject.completionIdentity(input, options), true), true);
      if (keepRemoteTask) {
        assert.equal(outcomes[0].warning, undefined);
        assert.equal(deletes, 0);
      } else {
        assert.match(outcomes[0].warning, /commit-task/);
        assert.equal(deletes, 1);
      }
    }
    assert.equal(posts, 1);
    assert.equal((await fs.readdir(dir)).some((name) => name.includes('.tmp-')), false);
  }));
}

test('new option and both Pi execute argument layouts remain supported', async () => sandbox(async (dir) => {
  assert.equal(extension.parseCommandArgs('clip.wav --keep-remote-task --json --overwrite').keepRemoteTask, true);
  let tool;
  extension.default({ registerTool(value) { tool = value; }, registerCommand() {} });
  assert.ok(tool.parameters.args[0].keepRemoteTask);
  const input = path.join(dir, 'clip.wav');
  await writeFile(input, 'audio');
  globalThis.fetch = async () => json(transcript);
  const params = { inputPath: input, mode: 'sync', baseUrl: 'http://asr.invalid', overwrite: true };
  const signal = new AbortController().signal;
  const updates = [];
  const update = (value) => updates.push(value);
  const ctx = { cwd: dir };
  const first = await tool.execute('id', params, signal, update, ctx);
  const second = await tool.execute('id', params, update, ctx, signal);
  assert.equal(first.details.outcomes[0].status, 'done');
  assert.equal(second.details.outcomes[0].status, 'done');
  assert.ok(updates.length > 0);
}));
