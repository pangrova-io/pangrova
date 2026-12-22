import assert from 'node:assert/strict';
import {execFileSync, spawnSync} from 'node:child_process';
import {mkdtempSync, mkdirSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {dirname, join} from 'node:path';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

const script = fileURLToPath(new URL('./check-pages-deployment-source.sh', import.meta.url));

test('Pages deploys the current inputs and rejects superseded or unproven artifacts', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'pages-freshness-'));
  const git = (...args) => execFileSync('git', args, {cwd, encoding: 'utf8'}).trim();
  const update = (path, value) => {
    mkdirSync(dirname(join(cwd, path)), {recursive: true});
    writeFileSync(join(cwd, path), value);
    git('add', path);
    git('commit', '-qm', path);
    return git('rev-parse', 'HEAD');
  };
  const check = (built, main) => spawnSync('bash', [script, built, main], {cwd, encoding: 'utf8'});
  const expect = (built, main, publish) => {
    const result = check(built, main);
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout.trim(), 'publish=' + publish);
  };
  try {
    git('init', '-q', '-b', 'main');
    git('config', 'user.email', 'docs@example.invalid');
    git('config', 'user.name', 'Docs fixture');
    const base = update('docs/home.md', 'v1');
    expect(base, base, true);
    const codeOnly = update('src/main.txt', 'unrelated');
    expect(base, codeOnly, true);
    for (const path of ['docs/home.md', 'README.md', 'website/pnpm-lock.yaml',
      'website/scripts/generate-website.mjs', '.github/actions/verify-website/action.yml',
      '.github/workflows/deploy-website.yml']) {
      const before = git('rev-parse', 'HEAD');
      const after = update(path, 'updated website source');
      expect(before, after, false);
      expect(after, after, true);
    }
    assert.notEqual(check('0'.repeat(40), 'HEAD').status, 0);
    assert.notEqual(check('main', 'HEAD').status, 0);
    assert.notEqual(check(base, 'unknown-ref').status, 0);
    const main = git('rev-parse', 'HEAD');
    git('checkout', '-qb', 'other', base);
    const other = update('docs/home.md', 'different branch');
    assert.notEqual(check(other, main).status, 0);
  } finally {
    rmSync(cwd, {force: true, recursive: true});
  }
});
