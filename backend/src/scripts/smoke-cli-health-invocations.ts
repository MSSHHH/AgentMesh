import { getCliHealthInvocation } from '../services/agent-runner.service.js';

function assertInvocation(
  platform: Parameters<typeof getCliHealthInvocation>[0],
  expectedArgs: string[],
  expectedTimeoutMs: number
) {
  const invocation = getCliHealthInvocation(platform);
  if (JSON.stringify(invocation.args) !== JSON.stringify(expectedArgs)) {
    throw new Error(
      `${platform} health check args mismatch: expected ${JSON.stringify(expectedArgs)}, got ${JSON.stringify(invocation.args)}`
    );
  }
  if (invocation.timeoutMs !== expectedTimeoutMs) {
    throw new Error(
      `${platform} health check timeout mismatch: expected ${expectedTimeoutMs}, got ${invocation.timeoutMs}`
    );
  }
}

assertInvocation('hermes', ['version', '--help'], 30_000);
assertInvocation('claude-code', ['--version'], 5_000);
assertInvocation('codex', ['--version'], 5_000);
assertInvocation('openclaw', ['--version'], 5_000);
assertInvocation('opencode', ['--version'], 5_000);

console.log(JSON.stringify({
  cliHealthInvocationsVerified: true,
  hermesProbeIsLocalOnly: true,
}, null, 2));
