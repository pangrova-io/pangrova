import assert from 'node:assert/strict';
import {mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync} from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {checkPublication, checkPublicationConfig} from './check-doc-publication.mjs';

const asset = 'operations/game-day/tools/measure-recovery-time.sh';
const source = '---\ntitle: "Read data"\ndescription: "Read governed data through SQL"\n---\n\n# Read data\n\nRun an authorized query.\n';
const overview = source.replace('---\n\n# Read data', 'slug: /\n---\n\n# Read data');
const page = (path) => ({path, audience: 'data-users', purpose: 'Read governed data'});
const doc = (id) => ({type: 'doc', id});
const ref = (id) => ({type: 'ref', id});

function fixture(t) {
  const root = mkdtempSync(path.join(os.tmpdir(), 'pangrova-doc-publication-'));
  t.after(() => rmSync(root, {force: true, recursive: true}));
  function write(relative, content = source) {
    const file = path.join(root, relative);
    mkdirSync(path.dirname(file), {recursive: true});
    writeFileSync(file, content);
  }
  write('introduction.md', overview);
  write(asset, '#!/bin/sh\n');
  return {
    root, write,
    inventory: {schemaVersion: 1, pages: [page('introduction.md')],
      nonPublishedAssets: [{path: asset, purpose: 'Existing repository-only measurement tool'}]},
    sidebars: {docs: [doc('introduction')], reference: [ref('introduction')]},
  };
}

async function verify(t, mutate, message) {
  const f = fixture(t);
  mutate(f);
  const result = await checkPublication(f.root, f.inventory, f.sidebars);
  if (message) {
    for (const pattern of Array.isArray(message) ? message : [message]) {
      assert.match(result.errors.join('\n'), pattern);
    }
  } else assert.deepEqual(result.errors, []);
}

test('accepts an intentionally registered formal page with an explicit category owner and cross-reference', async (t) => {
  await verify(t, (f) => {
    f.write('guides/read-data.mdx');
    f.inventory.pages.push(page('guides/read-data.mdx'));
    f.sidebars.docs.push({type: 'category', label: 'Read data',
      link: doc('guides/read-data'), items: []});
    f.sidebars.reference.push(ref('guides/read-data'));
  });
});

test('rejects an unregistered Markdown page even when its metadata is valid', async (t) => {
  await verify(t, (f) => f.write('guides/working-notes.md'), /working-notes.md: unregistered/);
});

test('rejects hidden, ignored and unsupported temporary files', async (t) => {
  await verify(t, (f) => {
    f.write('_working.md');
    f.write('.draft/temporary.md');
    f.write('notes.tmp', 'scratch');
    f.write('extra.sh', 'echo hello');
  }, [/_working\.md: unregistered/, /\.draft\/temporary\.md: unregistered/, /extra\.sh: unregistered/, /notes\.tmp: unregistered/]);
});

test('rejects extra asset exceptions, including another repository script', async (t) => {
  await verify(t, (f) => {
    f.inventory.nonPublishedAssets.push({path: 'temporary.sh', purpose: 'Temporary tool'});
    f.write('temporary.sh', '#!/bin/sh\n');
  }, /Only the existing recovery measurement tool/);
});

test('requires a real file for each declared path and for the existing tool', async (t) => {
  await verify(t, (f) => {
    f.inventory.pages.push(page('guides/missing.md'));
    f.sidebars.docs.push(doc('guides/missing'));
    rmSync(path.join(f.root, asset));
  }, /declared supporting asset is missing[\s\S]*guides\/missing.md: registered source is missing/);
});

test('rejects invalid audience and empty editorial purpose', async (t) => {
  await verify(t, (f) => {
    f.inventory.pages[0].audience = 'internal';
    f.inventory.pages[0].purpose = ' ';
  }, /valid reader audience and purpose/);
});

test('rejects missing front matter, non-string metadata, and empty content', async (t) => {
  await verify(t, (f) => {
    for (const [p, body] of [
      ['guides/missing.md', '# Missing metadata\n'],
      ['guides/number.md', source.replace('description: "Read governed data through SQL"', 'description: 42')],
      ['guides/empty.md', source.replace(/\n---\n[\s\S]*$/, '\n---\n')],
    ]) {
      f.write(p, body); f.inventory.pages.push(page(p)); f.sidebars.docs.push(doc(p.slice(0, -3)));
    }
  }, [/empty\.md: document content is required/, /missing\.md: YAML front matter is required/, /number\.md: nonempty title and description are required/]);
});

test('rejects malformed YAML and unavailable visibility flags', async (t) => {
  await verify(t, (f) => {
    f.write('guides/hidden.md', source.replace('---\n\n# Read data', 'draft: true\nunlisted: true\n---\n\n# Read data'));
    f.inventory.pages.push(page('guides/hidden.md')); f.sidebars.docs.push(doc('guides/hidden'));
    f.write('guides/bad.md', source.replace('description: "Read governed data through SQL"', 'description: : invalid'));
    f.inventory.pages.push(page('guides/bad.md')); f.sidebars.docs.push(doc('guides/bad'));
  }, /draft pages do not belong[\s\S]*unlisted pages do not belong[\s\S]*could not parse UTF-8\/YAML/);
});

test('rejects arbitrary custom IDs and routes', async (t) => {
  await verify(t, (f) => {
    f.write('guide.md', source.replace('---\n\n# Read data', 'id: hidden\nslug: /hidden\n---\n\n# Read data'));
    f.inventory.pages.push(page('guide.md')); f.sidebars.docs.push(doc('guide'));
  }, /document IDs derive from the registered source path[\s\S]*only the Overview has an explicit slug/);
});

test('rejects duplicate paths, document IDs and multiple navigation owners', async (t) => {
  await verify(t, (f) => {
    f.inventory.pages.push(page('introduction.md'), page('introduction.mdx'));
    f.write('introduction.mdx');
    f.sidebars.docs.push(doc('introduction'));
  }, /duplicate publication entry[\s\S]*duplicate document ID[\s\S]*exactly one sidebar owner/);
});

test('rejects an orphan page, dangling ref and autogenerated navigation', async (t) => {
  await verify(t, (f) => {
    f.write('guide.md'); f.inventory.pages.push(page('guide.md'));
    f.sidebars.docs.push({type: 'autogenerated', dirName: '.'});
    f.sidebars.reference.push(ref('not-registered'));
  }, /autogenerated items are not allowed[\s\S]*guide must have exactly one sidebar owner \(found 0\)[\s\S]*reference has no unique registered owner: not-registered/);
});

test('does not follow a symbolic link into the public source root', async (t) => {
  await verify(t, (f) => {
    symlinkSync(path.join(f.root, 'introduction.md'), path.join(f.root, 'linked.md'));
    f.inventory.pages.push(page('linked.md')); f.sidebars.docs.push(doc('linked'));
  }, /linked.md: symbolic links are not public source files/);
});

test('requires the Docusaurus config to publish only exact registered paths', () => {
  const inventory = {pages: [page('introduction.md'), page('guides/read-data.mdx')]};
  const build = (include, plugins = []) => ({plugins, presets: [['classic', {
    docs: {path: '../docs', sidebarPath: './sidebars.ts', include},
  }]]});
  assert.deepEqual(checkPublicationConfig(build(['guides/read-data.mdx', 'introduction.md']), inventory), []);
  assert.equal(checkPublicationConfig(build(['**/*.md']), inventory).length, 1);
  assert.equal(checkPublicationConfig(build(['introduction.md']), inventory).length, 1);
  const excluded = build(['introduction.md', 'guides/read-data.mdx']);
  excluded.presets[0][1].docs.exclude = ['guides/**'];
  assert.equal(checkPublicationConfig(excluded, inventory).length, 1);
  assert.equal(checkPublicationConfig(build(['introduction.md', 'guides/read-data.mdx'],
    ['@docusaurus/plugin-content-docs']), inventory).length, 1);
});
