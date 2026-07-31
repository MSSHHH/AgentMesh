import fs from 'node:fs';
import path from 'node:path';

const outputRoot = path.resolve('migration/python-adk2/contracts');
const fixtureRoot = path.join(outputRoot, 'workflow-dsl');
const validRoot = path.join(fixtureRoot, 'valid');
const invalidRoot = path.join(fixtureRoot, 'invalid');

const nodeKinds = ['worker', 'router', 'aggregator', 'judge', 'orchestrator', 'evaluator', 'optimizer'];

const schema = {
  $schema: 'https://json-schema.org/draft/2020-12/schema',
  $id: 'https://shrimpcrab.local/schemas/workflow-dsl-1.0.schema.json',
  title: 'ShrimpCrab Workflow DSL 1.0',
  description: 'Canonical persisted product workflow contract. Graph invariants are listed in x-shrimpcrab-graph-invariants.',
  type: 'object',
  additionalProperties: false,
  required: ['schemaVersion', 'name', 'description', 'entryNodeId', 'nodes', 'edges', 'execution'],
  properties: {
    schemaVersion: { const: '1.0' },
    name: { type: 'string', minLength: 1 },
    description: { type: 'string' },
    entryNodeId: { type: 'string', minLength: 1 },
    nodes: {
      type: 'array',
      minItems: 3,
      items: { $ref: '#/$defs/node' },
    },
    edges: {
      type: 'array',
      minItems: 2,
      items: { $ref: '#/$defs/edge' },
    },
    execution: { $ref: '#/$defs/execution' },
    metadata: { $ref: '#/$defs/metadata' },
  },
  $defs: {
    position: {
      type: 'object',
      additionalProperties: false,
      required: ['x', 'y'],
      properties: {
        x: { type: 'number' },
        y: { type: 'number' },
      },
    },
    nodeBase: {
      type: 'object',
      required: ['id', 'type', 'label'],
      properties: {
        id: { type: 'string', minLength: 1 },
        type: { enum: ['start', 'agent', 'condition', 'end'] },
        label: { type: 'string', minLength: 1 },
        position: { $ref: '#/$defs/position' },
      },
    },
    startNode: {
      allOf: [
        { $ref: '#/$defs/nodeBase' },
        {
          type: 'object',
          additionalProperties: false,
          required: ['id', 'type', 'label'],
          properties: {
            id: { type: 'string', minLength: 1 },
            type: { const: 'start' },
            label: { type: 'string', minLength: 1 },
            position: { $ref: '#/$defs/position' },
            outputKey: { type: 'string', minLength: 1 },
          },
        },
      ],
    },
    agentNode: {
      allOf: [
        { $ref: '#/$defs/nodeBase' },
        {
          type: 'object',
          additionalProperties: false,
          required: ['id', 'type', 'label'],
          properties: {
            id: { type: 'string', minLength: 1 },
            type: { const: 'agent' },
            label: { type: 'string', minLength: 1 },
            position: { $ref: '#/$defs/position' },
            outputKey: { type: 'string', minLength: 1 },
            agentInstanceId: { type: 'string', minLength: 1 },
            role: { type: 'string' },
            kind: { enum: nodeKinds },
            inputTemplate: { type: 'string' },
            isManager: { type: 'boolean' },
          },
        },
      ],
    },
    conditionNode: {
      allOf: [
        { $ref: '#/$defs/nodeBase' },
        {
          type: 'object',
          additionalProperties: false,
          required: ['id', 'type', 'label', 'expression'],
          properties: {
            id: { type: 'string', minLength: 1 },
            type: { const: 'condition' },
            label: { type: 'string', minLength: 1 },
            position: { $ref: '#/$defs/position' },
            expression: { type: 'string', minLength: 1 },
          },
        },
      ],
    },
    endNode: {
      allOf: [
        { $ref: '#/$defs/nodeBase' },
        {
          type: 'object',
          additionalProperties: false,
          required: ['id', 'type', 'label'],
          properties: {
            id: { type: 'string', minLength: 1 },
            type: { const: 'end' },
            label: { type: 'string', minLength: 1 },
            position: { $ref: '#/$defs/position' },
            resultKey: { type: 'string', minLength: 1 },
          },
        },
      ],
    },
    node: {
      oneOf: [
        { $ref: '#/$defs/startNode' },
        { $ref: '#/$defs/agentNode' },
        { $ref: '#/$defs/conditionNode' },
        { $ref: '#/$defs/endNode' },
      ],
    },
    edge: {
      type: 'object',
      additionalProperties: false,
      required: ['id', 'from', 'to'],
      properties: {
        id: { type: 'string', minLength: 1 },
        from: { type: 'string', minLength: 1 },
        to: { type: 'string', minLength: 1 },
        branch: { enum: ['yes', 'no'] },
        label: { type: 'string' },
      },
    },
    execution: {
      type: 'object',
      additionalProperties: false,
      required: ['mode', 'maxConcurrency', 'timeoutSec'],
      properties: {
        mode: { enum: ['dag', 'state-machine'] },
        maxConcurrency: { type: 'integer', minimum: 1 },
        timeoutSec: { type: 'integer', minimum: 1 },
        maxIterations: { type: 'integer', minimum: 1 },
      },
      allOf: [
        {
          if: { properties: { mode: { const: 'state-machine' } }, required: ['mode'] },
          then: { required: ['maxIterations'] },
        },
      ],
    },
    warning: {
      type: 'object',
      additionalProperties: false,
      required: ['code', 'message'],
      properties: {
        code: { type: 'string', minLength: 1 },
        message: { type: 'string', minLength: 1 },
      },
    },
    metadata: {
      type: 'object',
      additionalProperties: false,
      properties: {
        source: { enum: ['canvas', 'natural-language', 'template', 'fallback'] },
        generatedBy: { type: 'string' },
        collaborationPattern: { type: 'string' },
        warnings: { type: 'array', items: { $ref: '#/$defs/warning' } },
      },
    },
  },
  'x-shrimpcrab-graph-invariants': [
    'Node IDs and edge IDs are unique.',
    'Exactly one start node exists and entryNodeId references it.',
    'At least one agent and one end node exist.',
    'Every edge references existing nodes; start has no incoming edges and end has no outgoing edges.',
    'Every non-start node has an incoming edge and every non-end node has an outgoing edge.',
    'All nodes are reachable from entryNodeId and every reachable non-end node has a path to an end.',
    'Condition nodes have exactly one yes and one no outgoing branch.',
    'DAG mode is acyclic; cyclic graphs use state-machine mode with maxIterations.',
  ],
};

function workflow(name, nodes, edges, execution = {}) {
  return {
    schemaVersion: '1.0',
    name,
    description: `${name} contract fixture`,
    entryNodeId: 'start',
    nodes,
    edges,
    execution: { mode: 'dag', maxConcurrency: 2, timeoutSec: 1800, ...execution },
    metadata: { source: 'template', generatedBy: 'contract-fixture-generator' },
  };
}

const start = { id: 'start', type: 'start', label: 'Input', outputKey: 'user_task' };
const end = { id: 'end', type: 'end', label: 'Output', resultKey: 'final_output' };
const agent = (id, kind = 'worker', extra = {}) => ({
  id,
  type: 'agent',
  label: id,
  kind,
  inputTemplate: '{{upstream_outputs}}',
  outputKey: `${id}_output`,
  ...extra,
});
const edge = (id, from, to, extra = {}) => ({ id, from, to, ...extra });

const valid = {
  'linear.json': workflow(
    'Linear',
    [start, agent('worker'), end],
    [edge('e1', 'start', 'worker'), edge('e2', 'worker', 'end')],
  ),
  'parallel.json': workflow(
    'Parallel fan-out and aggregate',
    [start, agent('research'), agent('review'), agent('merge', 'aggregator'), end],
    [
      edge('e1', 'start', 'research'),
      edge('e2', 'start', 'review'),
      edge('e3', 'research', 'merge'),
      edge('e4', 'review', 'merge'),
      edge('e5', 'merge', 'end'),
    ],
    { maxConcurrency: 4 },
  ),
  'conditional.json': workflow(
    'Conditional',
    [start, agent('draft'), { id: 'quality', type: 'condition', label: 'Quality gate', expression: 'score >= 0.8' }, agent('revise', 'optimizer'), end],
    [
      edge('e1', 'start', 'draft'),
      edge('e2', 'draft', 'quality'),
      edge('e3', 'quality', 'end', { branch: 'yes' }),
      edge('e4', 'quality', 'revise', { branch: 'no' }),
      edge('e5', 'revise', 'end'),
    ],
  ),
  'cyclic.json': workflow(
    'Bounded evaluator optimizer loop',
    [start, agent('optimizer', 'optimizer'), agent('evaluator', 'evaluator'), { id: 'done', type: 'condition', label: 'Done?', expression: 'score >= 0.9' }, end],
    [
      edge('e1', 'start', 'optimizer'),
      edge('e2', 'optimizer', 'evaluator'),
      edge('e3', 'evaluator', 'done'),
      edge('e4', 'done', 'end', { branch: 'yes' }),
      edge('e5', 'done', 'optimizer', { branch: 'no' }),
    ],
    { mode: 'state-machine', maxIterations: 3 },
  ),
  'handoff.json': workflow(
    'Explicit specialist handoff',
    [start, agent('router', 'router', { role: 'triage', isManager: true }), agent('specialist', 'worker', { role: 'specialist', agentInstanceId: 'fixture-specialist' }), end],
    [
      edge('e1', 'start', 'router'),
      edge('e2', 'router', 'specialist', { label: 'handoff' }),
      edge('e3', 'specialist', 'end'),
    ],
  ),
  'fallback.json': {
    ...workflow(
      'Stable fallback',
      [start, agent('fallback-worker'), end],
      [edge('e1', 'start', 'fallback-worker'), edge('e2', 'fallback-worker', 'end')],
    ),
    metadata: {
      source: 'fallback',
      generatedBy: 'fallback-parser',
      warnings: [{ code: 'fallback_linear_only', message: 'Fallback generation uses a stable linear graph.' }],
    },
  },
};

const invalid = {};
function addInvalid(name, fixture, expectedErrors) {
  invalid[`${name}.json`] = fixture;
  return { file: `invalid/${name}.json`, expectedErrors };
}

const invalidExpectations = [
  addInvalid('unsupported-version', { ...structuredClone(valid['linear.json']), schemaVersion: '2.0' }, ['unsupported_schema_version']),
  addInvalid('missing-start', workflow('Missing start', [agent('worker'), end], [edge('e1', 'worker', 'end')]), ['invalid_start_count', 'entry_not_start']),
  addInvalid('duplicate-node-id', workflow('Duplicate node', [start, agent('worker'), { ...end, id: 'worker' }], [edge('e1', 'start', 'worker'), edge('e2', 'worker', 'worker')]), ['duplicate_node_id', 'self_loop']),
  addInvalid('missing-edge-target', workflow('Bad target', [start, agent('worker'), end], [edge('e1', 'start', 'worker'), edge('e2', 'worker', 'ghost')]), ['missing_edge_target', 'end_unreachable']),
  addInvalid('condition-missing-no', workflow('Missing no branch', [start, { id: 'gate', type: 'condition', label: 'Gate', expression: 'ok' }, end], [edge('e1', 'start', 'gate'), edge('e2', 'gate', 'end', { branch: 'yes' })]), ['missing_agent', 'condition_missing_no']),
  addInvalid('cycle-declared-as-dag', { ...structuredClone(valid['cyclic.json']), execution: { mode: 'dag', maxConcurrency: 2, timeoutSec: 1800 } }, ['cycle_requires_state_machine']),
  addInvalid('state-machine-without-max-iterations', { ...structuredClone(valid['linear.json']), execution: { mode: 'state-machine', maxConcurrency: 2, timeoutSec: 1800 } }, ['max_iterations_required']),
  addInvalid('zero-concurrency', { ...structuredClone(valid['linear.json']), execution: { mode: 'dag', maxConcurrency: 0, timeoutSec: 1800 } }, ['max_concurrency_minimum']),
];

const expectations = {
  schemaVersion: '1.0',
  valid: Object.keys(valid).map((file) => ({ file: `valid/${file}`, expectedErrors: [] })),
  invalid: invalidExpectations,
};

fs.mkdirSync(validRoot, { recursive: true });
fs.mkdirSync(invalidRoot, { recursive: true });
fs.writeFileSync(path.join(outputRoot, 'workflow-dsl-1.0.schema.json'), `${JSON.stringify(schema, null, 2)}\n`);
for (const [file, value] of Object.entries(valid)) {
  fs.writeFileSync(path.join(validRoot, file), `${JSON.stringify(value, null, 2)}\n`);
}
for (const [file, value] of Object.entries(invalid)) {
  fs.writeFileSync(path.join(invalidRoot, file), `${JSON.stringify(value, null, 2)}\n`);
}
fs.writeFileSync(path.join(fixtureRoot, 'fixture-expectations.json'), `${JSON.stringify(expectations, null, 2)}\n`);

console.log(JSON.stringify({
  schema: path.relative(process.cwd(), path.join(outputRoot, 'workflow-dsl-1.0.schema.json')),
  validFixtures: Object.keys(valid).length,
  invalidFixtures: Object.keys(invalid).length,
}));
