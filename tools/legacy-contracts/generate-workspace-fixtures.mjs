import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const AdmZip = require(path.resolve('backend/node_modules/adm-zip'));
const root = path.resolve('migration/python-adk2/contracts/workspace');
const fixtureRoot = path.join(root, 'fixture-root');

fs.mkdirSync(path.join(fixtureRoot, 'uploads'), { recursive: true });
fs.mkdirSync(path.join(fixtureRoot, 'artifacts', 'nested'), { recursive: true });
fs.mkdirSync(path.join(fixtureRoot, 'symlinks'), { recursive: true });
fs.mkdirSync(path.join(root, 'archives'), { recursive: true });

const files = {
  'uploads/unicode-你好.txt': 'UTF-8 upload fixture: 你好, ShrimpCrab 🦐🦀\n',
  'uploads/config.json': `${JSON.stringify({ enabled: true, tags: ['fixture', 'migration'] }, null, 2)}\n`,
  'artifacts/report.md': '# Fixture report\n\nA durable workflow artifact.\n',
  'artifacts/nested/result.json': `${JSON.stringify({ status: 'completed', score: 0.95 }, null, 2)}\n`,
};
for (const [relativePath, content] of Object.entries(files)) {
  fs.writeFileSync(path.join(fixtureRoot, relativePath), content);
}

const binaryBytes = Buffer.from([0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff]);
fs.writeFileSync(path.join(fixtureRoot, 'uploads', 'binary.dat'), binaryBytes);

const links = {
  'symlinks/internal-report': '../artifacts/report.md',
  'symlinks/escape-attempt': '../../../../outside-workspace.txt',
};
for (const [relativePath, target] of Object.entries(links)) {
  const linkPath = path.join(fixtureRoot, relativePath);
  try {
    fs.unlinkSync(linkPath);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  fs.symlinkSync(target, linkPath);
}

const zip = new AdmZip();
zip.addFile('safe/readme.txt', Buffer.from('Safe archive entry\n'));
zip.addFile('safe/nested/data.json', Buffer.from('{"fixture":true}\n'));
zip.addFile('large/repetitive-6mib.bin', Buffer.alloc(6 * 1024 * 1024, 0x41));
zip.addFile('../escape.txt', Buffer.from('Traversal archive entry; extraction must reject this path.\n'));
zip.addFile('/absolute.txt', Buffer.from('Absolute archive entry; extraction must reject this path.\n'));
const archivePath = path.join(root, 'archives', 'mixed-safety.zip');
zip.writeZip(archivePath);

function sha256(buffer) {
  return crypto.createHash('sha256').update(buffer).digest('hex');
}

const regularFiles = [];
for (const relativePath of [...Object.keys(files), 'uploads/binary.dat']) {
  const bytes = fs.readFileSync(path.join(fixtureRoot, relativePath));
  regularFiles.push({ path: relativePath, bytes: bytes.length, sha256: sha256(bytes) });
}

const archive = new AdmZip(archivePath);
const archiveEntries = archive.getEntries().filter((entry) => !entry.isDirectory).map((entry) => ({
  path: entry.entryName,
  uncompressedBytes: entry.header.size,
  disposition: entry.entryName.includes('..') || entry.entryName.startsWith('/') ? 'reject' : 'allow',
}));

const manifest = {
  formatVersion: 1,
  fixtureRoot: 'fixture-root',
  regularFiles,
  symlinks: Object.entries(links).map(([relativePath, target]) => ({
    path: relativePath,
    target,
    disposition: relativePath.includes('escape') ? 'reject-outside-root' : 'allow-inside-root',
  })),
  archive: {
    path: 'archives/mixed-safety.zip',
    bytes: fs.statSync(archivePath).size,
    sha256: sha256(fs.readFileSync(archivePath)),
    entries: archiveEntries,
    extractionPolicy: 'Reject absolute paths, traversal, symlink escapes, and entries whose resolved target leaves the extraction root.',
  },
  largeFile: {
    archiveEntry: 'large/repetitive-6mib.bin',
    uncompressedBytes: 6 * 1024 * 1024,
    generationRecipe: 'Buffer.alloc(6 * 1024 * 1024, 0x41)',
    expectedHandling: 'stream-with-size-limit',
  },
  pathCases: [
    { input: 'C:\\Users\\fixture\\project\\report.md', platform: 'posix', normalized: '/mnt/c/Users/fixture/project/report.md', disposition: 'allow-after-root-check' },
    { input: 'D:/workspace/artifact.json', platform: 'posix', normalized: '/mnt/d/workspace/artifact.json', disposition: 'allow-after-root-check' },
    { input: '/mnt/c/Users/fixture/project/report.md', platform: 'win32', normalized: 'C:\\Users\\fixture\\project\\report.md', disposition: 'allow-after-root-check' },
    { input: '../secrets.txt', platform: 'any', disposition: 'reject-traversal' },
    { input: 'uploads/../../secrets.txt', platform: 'any', disposition: 'reject-traversal' },
    { input: '/etc/passwd', platform: 'posix', disposition: 'reject-outside-root' },
    { input: '\\\\server\\share\\secret.txt', platform: 'win32', disposition: 'reject-unc-outside-root' },
    { input: 'uploads/%2e%2e/%2e%2e/secrets.txt', platform: 'any', disposition: 'reject-after-url-decoding' },
  ],
  expectedCoverage: ['uploads', 'archives', 'artifacts', 'symlinks', 'traversal', 'windows-paths', 'wsl-paths', 'large-files'],
};

fs.writeFileSync(path.join(root, 'workspace-fixture-manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
console.log(JSON.stringify({
  manifest: path.relative(process.cwd(), path.join(root, 'workspace-fixture-manifest.json')),
  regularFiles: regularFiles.length,
  symlinks: manifest.symlinks.length,
  archiveEntries: archiveEntries.length,
  pathCases: manifest.pathCases.length,
}));
