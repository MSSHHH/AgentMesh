#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const ts = require('../../backend/node_modules/typescript');

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '../..');
const outputDir = path.join(repoRoot, 'migration/python-adk2/contracts');

const routeSources = [
  {
    file: 'backend/src/index.ts',
    receiver: 'app',
    bases: [''],
  },
  {
    file: 'backend/src/routes/auth.routes.ts',
    receiver: 'router',
    bases: ['/auth'],
  },
  {
    file: 'backend/src/routes/agents.routes.ts',
    receiver: 'router',
    bases: ['/api/agents'],
  },
  {
    file: 'backend/src/routes/conversations.routes.ts',
    receiver: 'router',
    bases: ['/api/conversations'],
  },
  {
    file: 'backend/src/routes/upload.routes.ts',
    receiver: 'router',
    bases: ['/api/upload'],
  },
  {
    file: 'backend/src/routes/market.routes.ts',
    receiver: 'router',
    bases: ['/api/market'],
  },
  {
    file: 'backend/src/routes/social.routes.ts',
    receiver: 'router',
    bases: ['/api/social'],
  },
  {
    file: 'backend/src/routes/profile.routes.ts',
    receiver: 'router',
    bases: ['/api/profile'],
  },
  {
    file: 'backend/src/routes/providers.routes.ts',
    receiver: 'router',
    bases: ['/api/providers'],
  },
  {
    file: 'backend/src/routes/workflows.routes.ts',
    receiver: 'router',
    bases: ['/api/workflows'],
  },
  {
    file: 'backend/src/routes/projects.routes.ts',
    receiver: 'router',
    bases: ['/api/projects'],
  },
  {
    file: 'backend/src/routes/architectures.routes.ts',
    receiver: 'router',
    bases: ['/api/architectures', '/architectures'],
  },
  {
    file: 'backend/src/routes/integrations.routes.ts',
    receiver: 'router',
    bases: ['/api/integrations'],
  },
];

const httpMethods = new Set(['get', 'post', 'put', 'patch', 'delete']);
const sideEffectPattern =
  /(?:create|insert|update|patch|delete|remove|save|write|copy|move|start|stop|execute|cancel|publish|unpublish|adopt|deploy|cache|clean|import|upload|download|open|follow|like|register|login)/i;

function normalizePath(base, routePath) {
  const combined = `${base}/${routePath}`.replace(/\/+/g, '/');
  if (combined.length > 1 && combined.endsWith('/')) {
    return combined.slice(0, -1);
  }
  return combined || '/';
}

function getLine(sourceFile, node) {
  return sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile)).line + 1;
}

function getCallName(expression, sourceFile) {
  if (ts.isIdentifier(expression)) return expression.text;
  if (ts.isPropertyAccessExpression(expression)) {
    return `${getCallName(expression.expression, sourceFile)}.${expression.name.text}`;
  }
  return expression.getText(sourceFile);
}

function collectRequestFields(callText) {
  const result = {
    body: new Set(),
    params: new Set(),
    query: new Set(),
    multipart: new Set(),
  };

  for (const match of callText.matchAll(/\breq\.(body|params|query)\.([A-Za-z_$][\w$]*)/g)) {
    result[match[1]].add(match[2]);
  }

  for (const match of callText.matchAll(
    /\{([^{}]+)\}\s*=\s*req\.(body|params|query)\b/g
  )) {
    for (const rawPart of match[1].split(',')) {
      const name = rawPart
        .trim()
        .split(/[:=]/, 1)[0]
        ?.trim();
      if (name && /^[A-Za-z_$][\w$]*$/.test(name)) {
        result[match[2]].add(name);
      }
    }
  }

  for (const match of callText.matchAll(/\.single\(\s*['"]([^'"]+)['"]\s*\)/g)) {
    result.multipart.add(match[1]);
  }

  if (/\breq\.body\b/.test(callText) && result.body.size === 0) result.body.add('*');
  if (/\breq\.query\b/.test(callText) && result.query.size === 0) result.query.add('*');
  if (/\breq\.params\b/.test(callText) && result.params.size === 0) result.params.add('*');
  if (/\breq\.file\b/.test(callText) && result.multipart.size === 0) {
    result.multipart.add('*');
  }

  return Object.fromEntries(
    Object.entries(result).map(([key, values]) => [key, [...values].sort()])
  );
}

function collectResponseContract(routeCall, sourceFile) {
  const statuses = new Set();
  const responseMethods = new Set();
  const jsonKeys = new Set();
  const contentTypes = new Set();
  let sawResponse = false;

  function visit(node) {
    if (ts.isCallExpression(node)) {
      const name = getCallName(node.expression, sourceFile);
      if (name.endsWith('.status') && node.arguments.length > 0) {
        const value = node.arguments[0].getText(sourceFile);
        if (/^\d+$/.test(value)) statuses.add(Number(value));
      }

      for (const method of ['json', 'send', 'sendFile', 'download', 'redirect', 'end']) {
        if (name.endsWith(`.${method}`)) {
          responseMethods.add(method);
          sawResponse = true;
          if (method === 'json') contentTypes.add('application/json');
          if (method === 'sendFile' || method === 'download') contentTypes.add('file');
          if (name === `res.${method}`) {
            statuses.add(method === 'redirect' ? 302 : 200);
          }

          const firstArg = node.arguments[0];
          if (method === 'json' && firstArg && ts.isObjectLiteralExpression(firstArg)) {
            for (const property of firstArg.properties) {
              if (
                ts.isPropertyAssignment(property) ||
                ts.isShorthandPropertyAssignment(property) ||
                ts.isMethodDeclaration(property)
              ) {
                jsonKeys.add(property.name.getText(sourceFile).replace(/^['"]|['"]$/g, ''));
              } else if (ts.isSpreadAssignment(property)) {
                jsonKeys.add('*spread*');
              }
            }
          }
        }
      }

      if (name.endsWith('.type') || name.endsWith('.contentType')) {
        const value = node.arguments[0]?.getText(sourceFile).replace(/^['"]|['"]$/g, '');
        if (value) contentTypes.add(value);
      }
    }
    ts.forEachChild(node, visit);
  }

  visit(routeCall);
  if (sawResponse && statuses.size === 0) statuses.add(200);

  return {
    statuses: [...statuses].sort((a, b) => a - b),
    responseMethods: [...responseMethods].sort(),
    contentTypes: [...contentTypes].sort(),
    jsonKeys: [...jsonKeys].sort(),
  };
}

function collectCalledFunctions(routeCall, sourceFile) {
  const names = new Set();
  function visit(node) {
    if (ts.isCallExpression(node)) {
      const name = getCallName(node.expression, sourceFile);
      if (
        !name.startsWith('res.') &&
        !name.startsWith('console.') &&
        !name.startsWith('Array.') &&
        !['router', 'app'].includes(name)
      ) {
        names.add(name);
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(routeCall);
  return [...names].sort();
}

function scanSource(config) {
  const absoluteFile = path.join(repoRoot, config.file);
  const text = fs.readFileSync(absoluteFile, 'utf8');
  const sourceFile = ts.createSourceFile(
    absoluteFile,
    text,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TS
  );

  const globalAuthPositions = [];
  const routes = [];

  function visit(node) {
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const receiver = node.expression.expression.getText(sourceFile);
      const method = node.expression.name.text;
      const firstArg = node.arguments[0];

      if (
        receiver === config.receiver &&
        method === 'use' &&
        node.arguments.some(
          (argument) => ts.isIdentifier(argument) && argument.text === 'authMiddleware'
        )
      ) {
        globalAuthPositions.push(node.getStart(sourceFile));
      }

      if (
        receiver === config.receiver &&
        httpMethods.has(method) &&
        firstArg &&
        (ts.isStringLiteral(firstArg) || ts.isNoSubstitutionTemplateLiteral(firstArg))
      ) {
        const routePath = firstArg.text;
        const routePosition = node.getStart(sourceFile);
        const explicitAuth = node.arguments.some(
          (argument) => ts.isIdentifier(argument) && argument.text === 'authMiddleware'
        );
        const inheritedAuth = globalAuthPositions.some(
          (position) => position < routePosition
        );
        const callText = node.getText(sourceFile);
        const calledFunctions = collectCalledFunctions(node, sourceFile);
        const response = collectResponseContract(node, sourceFile);

        for (const base of config.bases) {
          routes.push({
            method: method.toUpperCase(),
            path: normalizePath(base, routePath),
            authentication: explicitAuth || inheritedAuth ? 'required' : 'public',
            request: collectRequestFields(callText),
            response,
            sideEffectHints: calledFunctions.filter((name) => sideEffectPattern.test(name)),
            calledFunctions,
            source: {
              file: config.file,
              line: getLine(sourceFile, node),
              mount: base || '/',
            },
          });
        }
      }
    }
    ts.forEachChild(node, visit);
  }

  visit(sourceFile);
  return routes;
}

const routes = routeSources
  .flatMap(scanSource)
  .sort((left, right) =>
    left.path.localeCompare(right.path) || left.method.localeCompare(right.method)
  );

const declarationCount = routes.filter(
  (route) => route.source.mount !== '/architectures'
).length;
const routeGroups = Object.groupBy
  ? Object.groupBy(routes, (route) => route.source.file)
  : routes.reduce((groups, route) => {
      (groups[route.source.file] ??= []).push(route);
      return groups;
    }, {});

const inventory = {
  generatedAt: new Date().toISOString(),
  generator: 'tools/legacy-contracts/inventory.mjs',
  sourceRoot: 'backend/src',
  summary: {
    routeDeclarations: declarationCount,
    mountedEndpoints: routes.length,
    authenticatedEndpoints: routes.filter(
      (route) => route.authentication === 'required'
    ).length,
    publicEndpoints: routes.filter((route) => route.authentication === 'public').length,
    sourceGroups: Object.keys(routeGroups).length,
  },
  notes: [
    'Request and response fields are static source observations and must be augmented by runtime fixtures.',
    'Architecture routes are mounted at both /api/architectures and /architectures.',
    'sideEffectHints are conservative call-name hints, not proof that a transaction commits.',
    'Routes declared before router.use(authMiddleware) remain public; later routes are marked required.',
  ],
  endpoints: routes,
};

fs.mkdirSync(outputDir, { recursive: true });
fs.writeFileSync(
  path.join(outputDir, 'http-inventory.json'),
  `${JSON.stringify(inventory, null, 2)}\n`
);

const markdown = [
  '# Legacy HTTP Contract Inventory',
  '',
  `Generated by \`${inventory.generator}\`.`,
  '',
  '## Summary',
  '',
  `- Route declarations: ${inventory.summary.routeDeclarations}`,
  `- Mounted endpoints: ${inventory.summary.mountedEndpoints}`,
  `- Authentication required: ${inventory.summary.authenticatedEndpoints}`,
  `- Public: ${inventory.summary.publicEndpoints}`,
  `- Source groups: ${inventory.summary.sourceGroups}`,
  '',
  'The JSON inventory is authoritative for machine comparison. Fields are static source observations and runtime fixtures provide the behavioral contract.',
  '',
  '## Endpoints',
  '',
  '| Method | Path | Auth | Request fields | Statuses | Response | Side-effect hints | Source |',
  '|---|---|---|---|---|---|---|---|',
  ...routes.map((route) => {
    const requestFields = Object.entries(route.request)
      .filter(([, values]) => values.length > 0)
      .map(([kind, values]) => `${kind}:${values.join(',')}`)
      .join('<br>');
    return `| ${route.method} | \`${route.path}\` | ${route.authentication} | ${requestFields || '—'} | ${route.response.statuses.join(', ') || 'dynamic'} | ${route.response.responseMethods.join(', ') || 'dynamic'} | ${route.sideEffectHints.join('<br>') || '—'} | \`${route.source.file}:${route.source.line}\` |`;
  }),
  '',
].join('\n');

fs.writeFileSync(path.join(outputDir, 'http-inventory.md'), markdown);

console.log(
  JSON.stringify(
    {
      outputDir: path.relative(repoRoot, outputDir),
      ...inventory.summary,
    },
    null,
    2
  )
);
