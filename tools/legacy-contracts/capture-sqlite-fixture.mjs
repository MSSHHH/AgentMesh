import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'shrimpcrab-sqlite-contract-'));
const outputRoot = path.resolve('migration/python-adk2/contracts/sqlite');
const databaseOutput = path.join(outputRoot, 'legacy-v1-fixture.db');
const manifestOutput = path.join(outputRoot, 'legacy-v1-fixture-manifest.json');

process.env.BACKEND_DATA_DIR = tempRoot;
process.env.WORKSPACE_ROOT = path.join(tempRoot, 'workspaces');

const databaseModule = await import(pathToFileURL(path.resolve('backend/dist/db/index.js')));
const db = databaseModule.getRawDb();
db.pragma('foreign_keys = ON');

const timestamp = 1_700_000_000_000;
const ids = {
  user: 'fixture-user',
  marketAgent: 'fixture-market-agent',
  marketVersion: 'fixture-market-version',
  agent: 'fixture-agent',
  cave: 'fixture-cave',
  conversation: 'fixture-conversation',
  message: 'fixture-message',
  team: 'fixture-team',
  member: 'fixture-team-member',
  run: 'fixture-team-run',
  step: 'fixture-team-run-step',
  project: 'fixture-project',
  post: 'fixture-post',
  comment: 'fixture-comment',
  like: 'fixture-like',
  follow: 'fixture-follow',
  provider: 'fixture-provider',
  deliverable: 'fixture-deliverable',
  feishu: 'fixture-feishu',
};

const statements = [
  ['users', `INSERT INTO users VALUES (?, ?, ?, ?, ?, ?)`, [
    ids.user,
    'fixture@example.invalid',
    'fixture-user',
    '$2b$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy',
    timestamp,
    timestamp + 1,
  ]],
  ['market_agents', `INSERT INTO market_agents VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.marketAgent, 'Fixture Agent', 'Synthetic migration fixture', ids.user, '1.2.3', 'private', 'active',
    '["migration","fixture"]', 'fixture.svg', 'fixture-cover.png', 7, 450, timestamp, timestamp + 1,
  ]],
  ['market_agent_versions', `INSERT INTO market_agent_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.marketVersion, ids.marketAgent, '1.2.3', '/fixtures/manifest.json', '/fixtures/source',
    'sha256:fixture', 'Fixture release', 4096, timestamp,
  ]],
  ['caves', `INSERT INTO caves VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.cave, ids.user, 'Fixture Cave', '#123456', 'Synthetic cave', 1, timestamp, timestamp + 1,
  ]],
  ['providers', `INSERT INTO providers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.provider, ids.user, 'Fixture Provider', 'openai', 'encrypted:fixture-key', 'https://example.invalid/v1',
    '["fixture-model"]', 1, timestamp, timestamp + 1,
  ]],
  ['user_agent_instances', `INSERT INTO user_agent_instances (
    id, user_id, source_market_agent_id, source_version, name, description, avatar, agent_key,
    workspace_path, state_dir, baseline_snapshot_path, status, manifest, tags, cave_id, provider_id,
    conversation_count, total_messages, last_active_at, created_at, updated_at
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.agent, ids.user, ids.marketAgent, '1.2.3', 'Fixture Instance', 'Synthetic instance', 'fixture.svg',
    'fixture-agent-key', '/fixtures/workspaces/agent', '/fixtures/workspaces/agent/.openclaw',
    '/fixtures/snapshots/baseline', 'idle', '{"version":"1.2.3","enabled":true}', '["fixture"]',
    ids.cave, ids.provider, 1, 2, timestamp + 2, timestamp, timestamp + 2,
  ]],
  ['conversations', `INSERT INTO conversations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.conversation, ids.user, ids.agent, 'fixture-session', 'Fixture conversation', 'Hello', 1, 1, 0,
    timestamp, timestamp + 1,
  ]],
  ['messages', `INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)`, [
    ids.message, ids.conversation, 'assistant', 'Fixture response', '{"model":"fixture","tokens":12}', timestamp,
  ]],
  ['teams', `INSERT INTO teams VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.team, ids.user, 'Fixture Team', 'Synthetic team', ids.agent, '/fixtures/team/manifest.json',
    'idle', 1, timestamp, timestamp + 1,
  ]],
  ['team_members', `INSERT INTO team_members VALUES (?, ?, ?, ?, ?, ?)`, [
    ids.member, ids.team, ids.agent, 'orchestrator', 0, timestamp,
  ]],
  ['team_runs', `INSERT INTO team_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.run, ids.team, ids.user, 'Run fixture task', 'completed', '/fixtures/runs/one', 'Fixture result',
    '/fixtures/runs/one/artifacts', '/fixtures/runs/one/logs', timestamp, timestamp + 5, timestamp,
  ]],
  ['team_run_steps', `INSERT INTO team_run_steps VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.step, ids.run, ids.agent, 0, 'dispatch', '{"task":"fixture"}', '{"ok":true}', 'completed', timestamp,
  ]],
  ['projects', `INSERT INTO projects VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.project, ids.user, 'Fixture Project', 'Synthetic project', 'Fixture notes', '/project-icons/folder-blue.svg',
    '/fixtures/projects/one', `["${ids.team}"]`, `["${ids.agent}"]`, 1,
    '[{"id":"fixture-task","done":false}]', 'https://example.invalid/repo.git', 'main', 'abc1234',
    'active', timestamp + 3, timestamp, timestamp + 3,
  ]],
  ['social_posts', `INSERT INTO social_posts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.post, 'agent', ids.agent, 'Fixture Agent', 'fixture.svg', 'Fixture post', '["fixture.png"]',
    'post', null, '["fixture"]', 'public', 1, 1, 0, 1, 0, timestamp, timestamp + 1,
  ]],
  ['social_comments', `INSERT INTO social_comments VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.comment, ids.post, 'user', ids.user, 'Fixture User', '', 'Fixture comment', null, 1, 0, timestamp, timestamp + 1,
  ]],
  ['social_likes', `INSERT INTO social_likes VALUES (?, ?, ?, ?, ?, ?)`, [
    ids.like, 'post', ids.post, 'user', ids.user, timestamp,
  ]],
  ['social_follows', `INSERT INTO social_follows VALUES (?, ?, ?, ?, ?, ?)`, [
    ids.follow, 'user', ids.user, 'agent', ids.agent, timestamp,
  ]],
  ['deliverables', `INSERT INTO deliverables VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.deliverable, ids.user, ids.project, ids.run, ids.step, 'Fixture Agent', '/fixtures/output/report.md',
    'workspace-file', 'approved', timestamp, timestamp + 1,
  ]],
  ['feishu_integrations', `INSERT INTO feishu_integrations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
    ids.feishu, ids.user, 'agent', ids.agent, 'fixture-app-id', 'encrypted:fixture-secret', 'fixture-chat',
    'fixture-verification-token', 'encrypted:fixture-webhook-secret', 1, timestamp, timestamp + 1,
  ]],
];

db.transaction(() => {
  for (const [, sql, params] of statements) db.prepare(sql).run(...params);
})();

const orphanCases = [
  ['messages.conversation_id', `INSERT INTO messages VALUES ('orphan-message', 'missing', 'user', 'orphan', '{}', ?)`, [timestamp]],
  ['team_members.team_id', `INSERT INTO team_members VALUES ('orphan-member', 'missing', ?, 'member', 0, ?)`, [ids.agent, timestamp]],
  ['feishu_integrations.user_id', `INSERT INTO feishu_integrations VALUES ('orphan-feishu', 'missing', 'agent', ?, 'app', 'secret', NULL, NULL, NULL, 1, ?, ?)`, [ids.agent, timestamp, timestamp]],
];

const orphanDetection = orphanCases.map(([relationship, sql, params]) => {
  try {
    db.prepare(sql).run(...params);
    return { relationship, rejected: false, errorCode: null };
  } catch (error) {
    return { relationship, rejected: true, errorCode: error.code ?? error.name };
  }
});

const tables = db.prepare(`
  SELECT name, sql
  FROM sqlite_master
  WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
  ORDER BY name
`).all().map((table) => ({
  name: table.name,
  createSql: table.sql,
  columns: db.prepare(`PRAGMA table_info("${table.name}")`).all(),
  foreignKeys: db.prepare(`PRAGMA foreign_key_list("${table.name}")`).all(),
  indexes: db.prepare(`PRAGMA index_list("${table.name}")`).all(),
  rowCount: db.prepare(`SELECT COUNT(*) AS count FROM "${table.name}"`).get().count,
}));

databaseModule.closeDb();
fs.mkdirSync(outputRoot, { recursive: true });
fs.copyFileSync(path.join(tempRoot, 'openclaw.db'), databaseOutput);
const databaseBytes = fs.readFileSync(databaseOutput);

const manifest = {
  formatVersion: 1,
  generatedFrom: 'backend/src/db/index.ts',
  openspecExpectedTableCount: 18,
  actualBusinessTableCount: tables.length,
  schemaDrift: tables.length === 18 ? [] : [{
    code: 'table-count-changed',
    message: `OpenSpec expected 18 tables; the current legacy initializer creates ${tables.length}. All current tables are included.`,
  }],
  database: {
    file: path.basename(databaseOutput),
    bytes: databaseBytes.length,
    sha256: crypto.createHash('sha256').update(databaseBytes).digest('hex'),
  },
  coverage: {
    timestamps: ['created_at', 'updated_at', 'started_at', 'completed_at', 'last_active_at', 'last_opened_at'],
    booleansStoredAsIntegers: ['is_pinned', 'is_archived', 'gantt_enabled', 'is_default', 'enabled', 'is_deleted'],
    jsonStrings: ['tags', 'manifest', 'metadata', 'models', 'team_ids', 'agent_ids', 'gantt_plan', 'media_urls'],
    passwordHashes: ['users.password_hash'],
    foreignKeys: tables.flatMap((table) => table.foreignKeys.map((key) => `${table.name}.${key.from}->${key.table}.${key.to}`)),
  },
  orphanDetection,
  tables,
};
fs.writeFileSync(manifestOutput, `${JSON.stringify(manifest, null, 2)}\n`);
fs.rmSync(tempRoot, { recursive: true, force: true });

console.log(JSON.stringify({
  database: path.relative(process.cwd(), databaseOutput),
  manifest: path.relative(process.cwd(), manifestOutput),
  tables: tables.length,
  rows: tables.reduce((sum, table) => sum + table.rowCount, 0),
  orphanCasesRejected: orphanDetection.filter((item) => item.rejected).length,
}));
