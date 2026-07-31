import fs from 'node:fs';
import path from 'node:path';

const root = path.resolve('migration/python-adk2/contracts/workflow-dsl');
const expectations = JSON.parse(fs.readFileSync(path.join(root, 'fixture-expectations.json'), 'utf8'));

function findCycle(nodeIds, edges) {
  const outgoing = new Map(nodeIds.map((id) => [id, []]));
  for (const edge of edges) outgoing.get(edge.from)?.push(edge.to);
  const visiting = new Set();
  const visited = new Set();
  function visit(id) {
    if (visiting.has(id)) return true;
    if (visited.has(id)) return false;
    visiting.add(id);
    if ((outgoing.get(id) ?? []).some(visit)) return true;
    visiting.delete(id);
    visited.add(id);
    return false;
  }
  return nodeIds.some(visit);
}

function validate(document) {
  const errors = new Set();
  const nodes = Array.isArray(document.nodes) ? document.nodes : [];
  const edges = Array.isArray(document.edges) ? document.edges : [];
  const nodeIds = nodes.map((node) => node.id);
  const nodeMap = new Map(nodes.map((node) => [node.id, node]));
  const starts = nodes.filter((node) => node.type === 'start');
  const ends = nodes.filter((node) => node.type === 'end');

  if (document.schemaVersion !== '1.0') errors.add('unsupported_schema_version');
  if (starts.length !== 1) errors.add('invalid_start_count');
  if (nodeMap.get(document.entryNodeId)?.type !== 'start') errors.add('entry_not_start');
  if (new Set(nodeIds).size !== nodeIds.length) errors.add('duplicate_node_id');
  if (!nodes.some((node) => node.type === 'agent')) errors.add('missing_agent');
  if (document.execution?.maxConcurrency < 1) errors.add('max_concurrency_minimum');
  if (document.execution?.mode === 'state-machine' && !(document.execution.maxIterations >= 1)) {
    errors.add('max_iterations_required');
  }

  for (const edge of edges) {
    if (!nodeMap.has(edge.from)) errors.add('missing_edge_source');
    if (!nodeMap.has(edge.to)) errors.add('missing_edge_target');
    if (edge.from === edge.to) errors.add('self_loop');
  }

  for (const node of nodes.filter((item) => item.type === 'condition')) {
    const branches = edges.filter((edge) => edge.from === node.id).map((edge) => edge.branch);
    if (!branches.includes('yes')) errors.add('condition_missing_yes');
    if (!branches.includes('no')) errors.add('condition_missing_no');
  }

  const reachable = new Set();
  const queue = nodeMap.has(document.entryNodeId) ? [document.entryNodeId] : [];
  while (queue.length > 0) {
    const id = queue.shift();
    if (reachable.has(id)) continue;
    reachable.add(id);
    for (const edge of edges.filter((item) => item.from === id)) {
      if (nodeMap.has(edge.to)) queue.push(edge.to);
    }
  }
  if (ends.some((node) => !reachable.has(node.id))) errors.add('end_unreachable');

  if (findCycle([...new Set(nodeIds)], edges) && document.execution?.mode !== 'state-machine') {
    errors.add('cycle_requires_state_machine');
  }
  return errors;
}

let checked = 0;
for (const category of ['valid', 'invalid']) {
  for (const expectation of expectations[category]) {
    const document = JSON.parse(fs.readFileSync(path.join(root, expectation.file), 'utf8'));
    const actual = validate(document);
    const missing = expectation.expectedErrors.filter((code) => !actual.has(code));
    if (missing.length > 0) {
      throw new Error(`${expectation.file} did not produce expected errors: ${missing.join(', ')}`);
    }
    if (category === 'valid' && actual.size > 0) {
      throw new Error(`${expectation.file} unexpectedly failed: ${[...actual].join(', ')}`);
    }
    checked += 1;
  }
}

console.log(JSON.stringify({
  verified: true,
  schemaVersion: expectations.schemaVersion,
  fixtures: checked,
  valid: expectations.valid.length,
  invalid: expectations.invalid.length,
}));
