#!/usr/bin/env node

import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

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
        else reject(new Error('Unable to allocate a port'));
      });
    });
  });
}

function normalize(value, tempRoot) {
  if (Array.isArray(value)) return value.map((item) => normalize(item, tempRoot));
  if (!value || typeof value !== 'object') {
    if (typeof value !== 'string') return value;
    return value
      .replaceAll(tempRoot, '<TEMP_ROOT>')
      .replace(
        /\b[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\b/gi,
        '<UUID>'
      )
      .replace(/\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\b/g, '<TIMESTAMP>');
  }

  const result = {};
  for (const [key, raw] of Object.entries(value)) {
    if (/password|secret|apiKey/i.test(key)) {
      result[key] = '<REDACTED>';
    } else if (/token/i.test(key)) {
      result[key] = '<TOKEN>';
    } else if (
      /(^id$|Id$|_id$)/.test(key) &&
      typeof raw === 'string' &&
      raw.length > 0
    ) {
      result[key] = '<ID>';
    } else if (/At$|timestamp/i.test(key) && raw !== null) {
      result[key] = '<TIMESTAMP>';
    } else if (/port/i.test(key) && raw !== null) {
      result[key] = '<PORT>';
    } else if (/path/i.test(key) && typeof raw === 'string') {
      result[key] = '<PATH>';
    } else {
      result[key] = normalize(raw, tempRoot);
    }
  }
  return result;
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
      // Backend is still starting.
    }
    await new Promise((resolve) => setTimeout(resolve, 150));
  }
  throw new Error(`Legacy backend health timeout\n${logs.join('')}`);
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

const scenarios = [
  { group: 'root', name: 'health', kind: 'success', method: 'GET', path: '/health' },
  {
    group: 'root',
    name: 'avatar-missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/agents/missing/avatar/missing.png',
  },
  {
    group: 'auth',
    name: 'register',
    kind: 'success',
    method: 'POST',
    path: '/auth/register',
    body: {
      email: 'contract@example.test',
      username: 'contract-user',
      password: 'Contract-Pass-123!',
    },
    captureToken: true,
  },
  {
    group: 'auth',
    name: 'login-invalid',
    kind: 'failure',
    method: 'POST',
    path: '/auth/login',
    body: { email: 'contract@example.test', password: 'wrong-password' },
  },
  {
    group: 'agents',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/agents',
    auth: true,
  },
  {
    group: 'agents',
    name: 'missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/agents/missing',
    auth: true,
  },
  {
    group: 'conversations',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/conversations',
    auth: true,
  },
  {
    group: 'conversations',
    name: 'missing-agent',
    kind: 'failure',
    method: 'GET',
    path: '/api/conversations/missing',
    auth: true,
  },
  {
    group: 'upload',
    name: 'template',
    kind: 'success',
    method: 'GET',
    path: '/api/upload/template',
    auth: true,
  },
  {
    group: 'upload',
    name: 'missing-name',
    kind: 'failure',
    method: 'POST',
    path: '/api/upload',
    auth: true,
    body: {},
  },
  {
    group: 'market',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/market?limit=2',
  },
  {
    group: 'market',
    name: 'missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/market/missing',
  },
  {
    group: 'social',
    name: 'feed',
    kind: 'success',
    method: 'GET',
    path: '/api/social/feed?limit=2',
    auth: true,
  },
  {
    group: 'social',
    name: 'missing-post',
    kind: 'failure',
    method: 'GET',
    path: '/api/social/posts/missing',
    auth: true,
  },
  {
    group: 'profile',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/profile',
  },
  {
    group: 'profile',
    name: 'invalid-file',
    kind: 'failure',
    method: 'GET',
    path: '/api/profile/not-an-image',
  },
  {
    group: 'providers',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/providers',
    auth: true,
  },
  {
    group: 'providers',
    name: 'missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/providers/missing',
    auth: true,
  },
  {
    group: 'workflows',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/workflows/executions',
    auth: true,
  },
  {
    group: 'workflows',
    name: 'missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/workflows/executions/missing',
    auth: true,
  },
  {
    group: 'projects',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/projects',
    auth: true,
  },
  {
    group: 'projects',
    name: 'missing',
    kind: 'failure',
    method: 'GET',
    path: '/api/projects/missing',
    auth: true,
  },
  {
    group: 'architectures',
    name: 'list',
    kind: 'success',
    method: 'GET',
    path: '/api/architectures',
    auth: true,
  },
  {
    group: 'architectures',
    name: 'legacy-alias-missing',
    kind: 'failure',
    method: 'GET',
    path: '/architectures/missing',
    auth: true,
  },
  {
    group: 'integrations',
    name: 'public-callback',
    kind: 'success',
    method: 'GET',
    path: '/api/integrations/feishu/agent/missing/token',
  },
  {
    group: 'integrations',
    name: 'invalid-scope',
    kind: 'failure',
    method: 'GET',
    path: '/api/integrations/feishu/webhook/invalid/missing',
    auth: true,
  },
];

const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'shrimpcrab-legacy-contracts-'));
const dataDir = path.join(tempRoot, 'data');
const workspaceRoot = path.join(tempRoot, 'workspaces');
const httpPort = await freePort();
const wsPort = await freePort();
const baseUrl = `http://127.0.0.1:${httpPort}`;
const logs = [];

const child = spawn(
  path.join(backendRoot, 'node_modules/.bin/tsx'),
  ['src/index.ts'],
  {
    cwd: backendRoot,
    detached: process.platform !== 'win32',
    stdio: ['ignore', 'pipe', 'pipe'],
    env: {
      ...process.env,
      PORT: String(httpPort),
      WS_PORT: String(wsPort),
      BACKEND_DATA_DIR: dataDir,
      WORKSPACE_ROOT: workspaceRoot,
      JWT_SECRET: 'legacy-contract-fixture-secret',
      CORS_ORIGIN: 'http://localhost:3000',
      NODE_ENV: 'test',
    },
  }
);

child.stdout.on('data', (chunk) => logs.push(chunk.toString()));
child.stderr.on('data', (chunk) => logs.push(chunk.toString()));

let token = '';
const fixtures = [];

try {
  await waitForHealth(baseUrl, child, logs);

  for (const scenario of scenarios) {
    const headers = { Accept: 'application/json' };
    if (scenario.body !== undefined) headers['Content-Type'] = 'application/json';
    if (scenario.auth) {
      if (!token) throw new Error(`No token available for ${scenario.group}/${scenario.name}`);
      headers.Authorization = `Bearer ${token}`;
    }

    const response = await fetch(`${baseUrl}${scenario.path}`, {
      method: scenario.method,
      headers,
      body: scenario.body === undefined ? undefined : JSON.stringify(scenario.body),
    });
    const raw = await response.text();
    let body;
    try {
      body = raw ? JSON.parse(raw) : null;
    } catch {
      body = `<NON_JSON:${Buffer.byteLength(raw)} bytes>`;
    }

    if (scenario.captureToken) {
      token = body?.accessToken || '';
      if (!token) throw new Error('Registration fixture did not return a token');
    }

    const isSuccess = response.status >= 200 && response.status < 400;
    if ((scenario.kind === 'success') !== isSuccess) {
      throw new Error(
        `${scenario.group}/${scenario.name} expected ${scenario.kind}, got ${response.status}: ${raw}`
      );
    }

    fixtures.push({
      group: scenario.group,
      name: scenario.name,
      kind: scenario.kind,
      request: {
        method: scenario.method,
        path: scenario.path,
        authenticated: Boolean(scenario.auth),
        body: normalize(scenario.body ?? null, tempRoot),
      },
      response: {
        status: response.status,
        contentType: response.headers.get('content-type')?.split(';')[0] || null,
        body: normalize(body, tempRoot),
      },
    });
  }

  const groups = [...new Set(fixtures.map((fixture) => fixture.group))].sort();
  const result = {
    generatedAt: new Date().toISOString(),
    generator: 'tools/legacy-contracts/capture-http-fixtures.mjs',
    isolation: {
      database: 'temporary SQLite database',
      workspace: 'temporary workspace root',
      credentials: 'fixture-only JWT secret and user',
    },
    summary: {
      groups: groups.length,
      scenarios: fixtures.length,
      successScenarios: fixtures.filter((fixture) => fixture.kind === 'success').length,
      failureScenarios: fixtures.filter((fixture) => fixture.kind === 'failure').length,
    },
    groups,
    fixtures,
  };

  fs.mkdirSync(outputDir, { recursive: true });
  fs.writeFileSync(
    path.join(outputDir, 'http-fixtures.json'),
    `${JSON.stringify(result, null, 2)}\n`
  );
  console.log(JSON.stringify(result.summary, null, 2));
} finally {
  await stopChild(child);
  fs.rmSync(tempRoot, { recursive: true, force: true });
}
