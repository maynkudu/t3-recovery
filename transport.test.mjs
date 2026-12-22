import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { zstdDecompressSync } from 'node:zlib';
import { createProxy, dailyTotals } from './transport.mjs';

const body = JSON.stringify({ input: 'π 📷 hello '.repeat(4096), store: false });

async function fixture(t, handler, provider = 'jarvis', hostname = 'jarvisai.to') {
  const calls = [], totals = [];
  async function start(server) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => { server.closeAllConnections(); server.close(); });
    return server.address().port;
  }
  const port = await start(http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    calls.push({ headers: req.headers, path: req.url, data: Buffer.concat(chunks) });
    handler(res, calls.length);
  }));
  const local = await start(createProxy((...args) => totals.push(args), (options, cb) => {
    assert.equal(options.hostname, hostname);
    return http.request({ ...options, hostname: '127.0.0.1', port }, cb);
  }, provider));
  const send = (payload = body, path = '/v1/responses') => fetch('http://127.0.0.1:' + local + path, {
    method: payload ? 'POST' : 'GET', body: payload,
    headers: { authorization: 'test-only', 'content-type': 'application/json' },
  });
  return { calls, totals, send };
}

test('simultaneous Unicode streams preserve each input and deliver the first event before completion', {timeout:5000}, async t => {
  const streams = [];
  const { calls, totals, send } = await fixture(t, res => {
    streams.push(res);
    res.write('data: first\n\n');
  });
  const replies = await Promise.all([send(), send(body + ' ')]);
  for (const res of replies) {
    const reader = res.body.getReader();
    assert.equal(new TextDecoder().decode((await reader.read()).value), 'data: first\n\n');
    reader.releaseLock();
  }
  for (const stream of streams) stream.end('data: last\n\n');
  for (const res of replies) {
    const reader = res.body.getReader();
    assert.equal(new TextDecoder().decode((await reader.read()).value), 'data: last\n\n');
    assert.ok((await reader.read()).done);
  }
  assert.deepEqual(calls.map(c => zstdDecompressSync(c.data).toString()).sort(), [body, body + ' ']);
  assert.ok(totals.every(([status, raw, sent]) => status === 200 && raw > sent));
  assert.equal(totals.length, 2);
});

test('provider routes have fixed destinations and separate usage counts', async t => {
  const root = mkdtempSync(join(tmpdir(), 'transport-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  assert.throws(() => createProxy(() => {}, undefined, 'other'), /Unknown provider/);
  dailyTotals(root)(200, 1100, 250);
  for (const [provider, hostname] of [['xingchi', 'api.xingchiapi.com'], ['omni', 'sub.omniai.cc']]) {
    const { send, calls, totals } = await fixture(t, res => res.end('ok'), provider, hostname);
    assert.equal(await (await send()).text(), 'ok');
    assert.equal(calls[0].headers['content-encoding'], undefined);
    assert.deepEqual(calls[0].data, Buffer.from(body));
    assert.equal(totals.length, 1);
    dailyTotals(root, provider)(...totals[0]);
  }
  const logs = readdirSync(root).map(file => JSON.parse(readFileSync(join(root, file), 'utf8')));
  assert.deepEqual(logs.map(l => l.provider).sort(), ['jarvis', 'omni', 'xingchi']);
  for (const log of logs) {
    assert.equal(log.requests, 1);
    assert.equal(log.bodyBytes, log.provider === 'jarvis' ? 250 : Buffer.byteLength(body));
  }
});

test('415 is returned once and disables compression for subsequent requests', async t => {
  const { send, calls } = await fixture(t, (res, n) => {
    res.writeHead(n === 1 ? 415 : 200);
    res.end('result');
  });
  assert.equal((await send()).status, 415);
  assert.equal((await send()).status, 200);
  assert.equal(calls.length, 2);
  assert.equal(calls[0].headers['content-encoding'], 'zstd');
  assert.equal(calls[1].data.toString(), body);
});

test('models, compact and retry hints pass through without replay', async t => {
  const { send, calls } = await fixture(t, res => {
    res.writeHead(429, { 'Retry-After': '18' });
    res.end('busy');
  });
  for (const [payload, path] of [[null,'/v1/models?q=test'], [body,'/v1/responses/compact']]) {
    const response = await send(payload, path);
    assert.equal(response.status, 429);
    assert.equal(response.headers.get('retry-after'), '18');
    assert.equal(await response.text(), 'busy');
    assert.equal(calls.at(-1).path, path);
    assert.equal(calls.at(-1).data.toString(), payload ?? '');
  }
  assert.equal((await send(body, '/v1/other')).status, 403);
  assert.equal(calls.length, 2);
});

test('client cancellation closes the upstream stream', {timeout:5000}, async t => {
  const closed = Promise.withResolvers();
  const { send, calls } = await fixture(t, res => {
    res.once('close', closed.resolve);
    res.write('data: first\n\n');
  });
  const response = await send();
  await response.body.cancel();
  await closed.promise;
  assert.equal(calls.length, 1);
});

test('broken upstream stream is never replayed or reported as complete', {timeout:5000}, async t => {
  let stream;
  const { send, calls } = await fixture(t, res => {
    stream = res;
    res.write('data: first\n\n');
  });
  const response = await send();
  stream.destroy();
  await assert.rejects(response.text());
  assert.equal(calls.length, 1);
});
