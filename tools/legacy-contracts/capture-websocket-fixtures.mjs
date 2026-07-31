#!/usr/bin/env node

import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { WebSocket } = require('../../backend/node_modules/ws');
const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '../..');
const backendRoot = path.join(repoRoot, 'backend');
const outputDir = path.join(repoRoot, 'migration/python-adk2/contracts');

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : null;
      server.close((error) => {
        if (error) reject(error);
        else if (port) resolve(port);
        else reject(new Error('Unable to allocate port'));
      });
    });
  });
}

async function waitForHealth(baseUrl, child, logs) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`Legacy backend exited early (${child.exitCode})\n${logs.join('')}`);
    }
    try {
      const response = await fetch(`${baseUrl}/health`);
      if (response.ok) return;
    } catch {
      // Still starting.
    }
    await new Promise((resolve) => setTimeout(resolve, 150));
  }
  throw new Error(`Legacy backend health timeout\n${logs.join('')}`);
}

async function waitForTcp(port, child, logs) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`Legacy backend exited early (${child.exitCode})\n${logs.join('')}`);
    }
    const connected = await new Promise((resolve) => {
      const socket = net.createConnection({ host: '127.0.0.1', port });
      socket.once('connect', () => {
        socket.destroy();
        resolve(true);
      });
      socket.once('error', () => resolve(false));
    });
    if (connected) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Legacy WebSocket port timeout\n${logs.join('')}`);
}

async function stopChild(child) {
  if (child.exitCode !== null || !child.pid) return;
  if (process.platform === 'win32') child.kill('SIGTERM');
  else {
    try {
      process.kill(-child.pid, 'SIGTERM');
    } catch {
      child.kill('SIGTERM');
    }
  }

  await Promise.race([
    new Promise((resolve) => child.once('exit', resolve)),
    new Promise((resolve) => setTimeout(resolve, 3_000)),
  ]);

  if (child.exitCode === null) {
    if (process.platform === 'win32') child.kill('SIGKILL');
    else {
      try {
        process.kill(-child.pid, 'SIGKILL');
      } catch {
        child.kill('SIGKILL');
      }
    }
  }
}

function withTimeout(promise, label, timeoutMs = 5_000) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timeout waiting for ${label}`)), timeoutMs);
    }),
  ]).finally(() => clearTimeout(timer));
}

function nextMessage(ws, label) {
  return withTimeout(
    new Promise((resolve, reject) => {
      const onMessage = (data) => {
        cleanup();
        try {
          resolve(JSON.parse(data.toString()));
        } catch (error) {
          reject(error);
        }
      };
      const onClose = (code, reason) => {
        cleanup();
        reject(new Error(`Closed before ${label}: ${code} ${reason.toString()}`));
      };
      const onError = (error) => {
        cleanup();
        reject(error);
      };
      const cleanup = () => {
        ws.off('message', onMessage);
        ws.off('close', onClose);
        ws.off('error', onError);
      };
      ws.once('message', onMessage);
      ws.once('close', onClose);
      ws.once('error', onError);
    }),
    label
  );
}

function nextClose(ws, label) {
  return withTimeout(
    new Promise((resolve, reject) => {
      ws.once('close', (code, reason) => {
        resolve({ code, reason: reason.toString() });
      });
      ws.once('error', reject);
    }),
    label
  );
}

function observeSocketTerminal(ws, label) {
  return withTimeout(
    new Promise((resolve) => {
      ws.once('close', (code, reason) =>
        resolve({ outcome: 'close', code, reason: reason.toString() })
      );
      ws.once('error', (error) =>
        resolve({ outcome: 'error', code: error.code || null, message: error.message })
      );
    }),
    label
  );
}

async function openAndRead(url, label) {
  const ws = new WebSocket(url);
  const message = await nextMessage(ws, `${label} connected message`);
  return { ws, message };
}

function normalize(value) {
  if (Array.isArray(value)) return value.map(normalize);
  if (!value || typeof value !== 'object') {
    if (typeof value !== 'string') return value;
    return value.replace(
      /\b[0-9a-f]{8,64}\b/gi,
      (match) => (match.length >= 16 ? '<ID>' : match)
    );
  }
  const result = {};
  for (const [key, raw] of Object.entries(value)) {
    if (/token|secret/i.test(key)) result[key] = '<REDACTED>';
    else if (/(^id$|Id$|sessionId|conversationId)/.test(key) && typeof raw === 'string') {
      result[key] = '<ID>';
    } else result[key] = normalize(raw);
  }
  return result;
}

const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'shrimpcrab-legacy-ws-'));
const httpPort = await freePort();
const wsPort = await freePort();
const httpBase = `http://127.0.0.1:${httpPort}`;
const wsBase = `ws://127.0.0.1:${wsPort}`;
const logs = [];
const child = spawn(path.join(backendRoot, 'node_modules/.bin/tsx'), ['src/index.ts'], {
  cwd: backendRoot,
  detached: process.platform !== 'win32',
  stdio: ['ignore', 'pipe', 'pipe'],
  env: {
    ...process.env,
    PORT: String(httpPort),
    WS_PORT: String(wsPort),
    BACKEND_DATA_DIR: path.join(tempRoot, 'data'),
    WORKSPACE_ROOT: path.join(tempRoot, 'workspaces'),
    JWT_SECRET: 'legacy-websocket-fixture-secret',
    CORS_ORIGIN: 'http://localhost:3000',
    NODE_ENV: 'test',
  },
});
child.stdout.on('data', (chunk) => logs.push(chunk.toString()));
child.stderr.on('data', (chunk) => logs.push(chunk.toString()));

const fixtures = [];

try {
  await waitForHealth(httpBase, child, logs);
  await waitForTcp(wsPort, child, logs);

  const registerResponse = await fetch(`${httpBase}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      email: 'websocket@example.test',
      username: 'websocket-user',
      password: 'Websocket-Pass-123!',
    }),
  });
  const registration = await registerResponse.json();
  const token = registration.accessToken;
  if (!token) throw new Error('Unable to create WebSocket fixture user');

  const agentResponse = await fetch(`${httpBase}/api/agents`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({
      name: 'WebSocket Fixture Agent',
      manifest: { platform: 'codex' },
    }),
  });
  const agentBody = await agentResponse.json();
  const agentId = agentBody.agent?.id;
  if (!agentId) throw new Error(`Unable to create fixture Agent: ${JSON.stringify(agentBody)}`);

  const workflowUrl =
    `${wsBase}/?token=${encodeURIComponent(token)}` +
    '&channel=workflow&projectId=fixture-project';
  const workflowFirst = await openAndRead(workflowUrl, 'workflow');
  fixtures.push({
    channel: 'workflow',
    interaction: 'connect',
    sent: null,
    received: normalize(workflowFirst.message),
  });

  workflowFirst.ws.send(JSON.stringify({ type: 'ping' }));
  fixtures.push({
    channel: 'workflow',
    interaction: 'ping-pong',
    sent: { type: 'ping' },
    received: normalize(await nextMessage(workflowFirst.ws, 'workflow pong')),
  });

  const workflowClosePromise = nextClose(workflowFirst.ws, 'workflow local close');
  workflowFirst.ws.close(1000, 'fixture complete');
  fixtures.push({
    channel: 'workflow',
    interaction: 'close',
    sent: { code: 1000, reason: 'fixture complete' },
    received: await workflowClosePromise,
  });

  const workflowReconnect = await openAndRead(workflowUrl, 'workflow reconnect');
  fixtures.push({
    channel: 'workflow',
    interaction: 'reconnect',
    sent: null,
    received: normalize(workflowReconnect.message),
  });
  workflowReconnect.ws.close(1000, 'fixture complete');

  const chatUrl =
    `${wsBase}/?token=${encodeURIComponent(token)}` +
    `&agentId=${encodeURIComponent(agentId)}`;
  const chatFirst = await openAndRead(chatUrl, 'chat');
  fixtures.push({
    channel: 'chat',
    interaction: 'connect',
    sent: null,
    received: normalize(chatFirst.message),
  });

  chatFirst.ws.send(JSON.stringify({ type: 'ping' }));
  fixtures.push({
    channel: 'chat',
    interaction: 'ping-pong',
    sent: { type: 'ping' },
    received: normalize(await nextMessage(chatFirst.ws, 'chat pong')),
  });

  chatFirst.ws.send(JSON.stringify({ type: 'unsupported' }));
  fixtures.push({
    channel: 'chat',
    interaction: 'unknown-message',
    sent: { type: 'unsupported' },
    received: normalize(await nextMessage(chatFirst.ws, 'unknown message error')),
  });

  chatFirst.ws.send('{not-json');
  fixtures.push({
    channel: 'chat',
    interaction: 'malformed-message',
    sent: '<MALFORMED_JSON>',
    received: normalize(await nextMessage(chatFirst.ws, 'malformed message error')),
  });

  chatFirst.ws.send(JSON.stringify({ type: 'message', payload: '' }));
  fixtures.push({
    channel: 'chat',
    interaction: 'empty-chat-message',
    sent: { type: 'message', payload: '' },
    received: normalize(await nextMessage(chatFirst.ws, 'empty chat message error')),
  });

  const chatClosePromise = nextClose(chatFirst.ws, 'chat local close');
  chatFirst.ws.close(1000, 'fixture complete');
  fixtures.push({
    channel: 'chat',
    interaction: 'close',
    sent: { code: 1000, reason: 'fixture complete' },
    received: await chatClosePromise,
  });

  const chatReconnect = await openAndRead(chatUrl, 'chat reconnect');
  fixtures.push({
    channel: 'chat',
    interaction: 'reconnect',
    sent: null,
    received: normalize(chatReconnect.message),
  });
  chatReconnect.ws.close(1000, 'fixture complete');

  const missingAgentSocket = new WebSocket(
    `${wsBase}/?token=${encodeURIComponent(token)}&agentId=missing`
  );
  fixtures.push({
    channel: 'chat',
    interaction: 'unauthorized-agent-close',
    sent: null,
    received: await nextClose(missingAgentSocket, 'missing Agent close'),
  });

  const serverExitPromise = new Promise((resolve) =>
    child.once('exit', (code, signal) => resolve({ code, signal }))
  );
  const invalidTokenSocket = new WebSocket(`${wsBase}/?token=invalid&channel=workflow`);
  const socketTerminal = await observeSocketTerminal(
    invalidTokenSocket,
    'invalid token terminal outcome'
  );
  const serverExit = await withTimeout(
    serverExitPromise,
    'legacy server exit after malformed JWT'
  );
  fixtures.push({
    channel: 'authentication',
    interaction: 'malformed-token-known-defect',
    sent: null,
    received: {
      socket: socketTerminal,
      serverProcess: serverExit,
    },
  });

  const result = {
    generatedAt: new Date().toISOString(),
    generator: 'tools/legacy-contracts/capture-websocket-fixtures.mjs',
    isolation: {
      database: 'temporary SQLite database',
      workspace: 'temporary workspace root',
      credentials: 'fixture-only JWT secret and user',
    },
    summary: {
      fixtures: fixtures.length,
      channels: [...new Set(fixtures.map((fixture) => fixture.channel))].sort(),
      interactions: [...new Set(fixtures.map((fixture) => fixture.interaction))].sort(),
    },
    knownDefects: [
      {
        id: 'legacy-ws-malformed-jwt-process-crash',
        fixture: 'authentication/malformed-token-known-defect',
        expectedReplacementBehavior:
          'Reject the connection with an authentication close code without terminating the WebSocket service.',
      },
    ],
    fixtures,
  };

  fs.mkdirSync(outputDir, { recursive: true });
  fs.writeFileSync(
    path.join(outputDir, 'websocket-fixtures.json'),
    `${JSON.stringify(result, null, 2)}\n`
  );
  console.log(JSON.stringify(result.summary, null, 2));
} catch (error) {
  const detail = error instanceof Error ? error.stack || error.message : String(error);
  throw new Error(`${detail}\n--- legacy backend logs ---\n${logs.join('')}`);
} finally {
  await stopChild(child);
  fs.rmSync(tempRoot, { recursive: true, force: true });
}
