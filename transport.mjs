import http from 'node:http';
import https from 'node:https';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { promisify } from 'node:util';
import { constants, zstdCompress } from 'node:zlib';

const compress = promisify(zstdCompress);
const maxBuffered = 64 * 1024 * 1024;
const providers = new Map([
  ['jarvis', { hostname: 'jarvisai.to', zstd: true }],
  ['xingchi', { hostname: 'api.xingchiapi.com', zstd: false }],
  ['omni', { hostname: 'sub.omniai.cc', zstd: false }],
]);
const routes = new Set(['GET /v1/models', 'POST /v1/responses', 'POST /v1/responses/compact']);
const hop = ['connection', 'proxy-connection', 'proxy-authorization', 'proxy-authenticate',
  'keep-alive', 'te', 'trailer', 'transfer-encoding', 'upgrade', 'host', 'expect'];

function headersForHop(headers) {
  const result = { ...headers };
  for (const name of [...hop, ...(headers.connection ?? '').toLowerCase().split(',')]) {
    delete result[name.trim()];
  }
  return result;
}

// Aggregate only. A dropped stream may have transferred less than its declared body size.
export function dailyTotals(root, provider = 'jarvis') {
  if (!providers.has(provider)) throw new Error('Unknown provider');
  // Keep appending to the original Jarvis ledger after upgrading.
  const suffix = provider === 'jarvis' ? '.json' : '-' + provider + '.json';
  mkdirSync(root, { recursive: true, mode: 0o700 });
  return (status, raw, sent) => {
    const path = join(root, new Date().toISOString().slice(0, 10) + suffix);
    const counts = existsSync(path) ? JSON.parse(readFileSync(path, 'utf8')) :
      { provider, requests: 0, originalBytes: 0, bodyBytes: 0, statuses: {} };
    counts.requests++;
    counts.originalBytes += raw;
    counts.bodyBytes += sent;
    counts.statuses[status] = (counts.statuses[status] ?? 0) + 1;
    writeFileSync(path + '.tmp', JSON.stringify(counts) + '\n', { mode: 0o600 });
    renameSync(path + '.tmp', path);
  };
}

export function createProxy(record, request = https.request, provider = 'jarvis') {
  const upstreamConfig = providers.get(provider);
  if (!upstreamConfig) throw new Error('Unknown provider');
  let buffered = 0;
  let disabled = !upstreamConfig.zstd;
  return http.createServer(async (req, res) => {
    const path = req.url.split('?')[0];
    if (req.method === 'GET' && path === '/') {
      res.writeHead(200, { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' });
      return res.end(provider + (disabled ? ' pass-through\n' : ' zstd ready\n'));
    }
    if (req.headers.origin || !routes.has(req.method + ' ' + path) || !req.headers.authorization) {
      res.writeHead(403);
      return res.end();
    }
    const headers = headersForHop(req.headers);
    const size = Number(headers['content-length']);
    const eligible = !disabled && path === '/v1/responses' && req.method === 'POST' &&
      !headers['content-encoding'] && !headers['content-digest'] && !headers.digest &&
      /^application\/json(?:;|$)/i.test(headers['content-type'] ?? '') &&
      Number.isSafeInteger(size) && size >= 1024 && size <= maxBuffered - buffered;
    let reserved = 0, raw = 0, sent = 0, status = 'interrupted';
    let upstream;
    const cancel = () => { if (!res.writableFinished) upstream?.destroy(); };
    res.once('close', cancel);
    try {
      let body;
      if (eligible) {
        buffered += reserved = size;
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        body = Buffer.concat(chunks);
        if (body.length !== size || !req.complete) throw new Error('incomplete input');
        raw = size;
        const encoded = await compress(body, {
          params: { [constants.ZSTD_c_compressionLevel]: 3 },
        });
        if (encoded.length < size) {
          body = encoded;
          headers['content-encoding'] = 'zstd';
          headers['content-length'] = String(encoded.length);
        }
      }
      if (res.destroyed) return;
      const response = await new Promise((resolve, reject) => {
        upstream = request({ hostname: upstreamConfig.hostname, port: 443, method: req.method,
          path: req.url, headers, timeout: 310000 }, resolve);
        upstream.once('timeout', () => upstream.destroy(new Error('idle timeout')));
        upstream.once('error', reject);
        if (body) {
          sent = body.length;
          upstream.end(body);
        } else {
          req.on('data', chunk => { raw += chunk.length; sent += chunk.length; });
          pipeline(req, upstream).catch(reject);
        }
      });
      if (response.statusCode === 415 && eligible && sent < raw) disabled = true;
      if (res.destroyed) { response.destroy(); return; }
      res.writeHead(response.statusCode, headersForHop(response.headers));
      res.flushHeaders();
      await pipeline(response, res);
      status = response.statusCode;
    } catch {
      upstream?.destroy();
      if (!res.headersSent && !res.destroyed) {
        res.writeHead(502);
        res.end();
      } else res.destroy();
    } finally {
      buffered -= reserved;
      try { record(status, raw, sent); }
      catch { console.error('Unable to update daily transport totals'); }
    }
  });
}

if (import.meta.main) {
  process.umask(0o077);
  const root = join(homedir(), '.local/state/t3-recovery/transport');
  const provider = process.argv[2] ?? 'jarvis';
  const server = createProxy(dailyTotals(root, provider), https.request, provider);
  if (process.env.LISTEN_PID !== String(process.pid) || process.env.LISTEN_FDS !== '1') {
    throw new Error('Start via the provider socket');
  }
  server.listen({ fd: 3 });
}
