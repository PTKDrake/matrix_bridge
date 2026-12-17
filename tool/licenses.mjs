// Writes assets/rust_licenses.json: the licences of the crates built into the app, for Flutter's licence page.
// Run from the repository root after changing Rust dependencies: node tool/licenses.mjs
import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const targets = ['aarch64-linux-android', 'armv7-linux-androideabi', 'x86_64-linux-android', 'aarch64-apple-ios', 'aarch64-apple-ios-sim'];

const crates = new Map();
for (const target of targets) {
  const metadata = JSON.parse(
    execFileSync('cargo', ['metadata', '--format-version', '1', '--locked', '--filter-platform', target], {
      cwd: 'rust',
      maxBuffer: 1 << 28,
    }),
  );
  const packages = new Map(metadata.packages.map((p) => [p.id, p]));
  const nodes = new Map(metadata.resolve.nodes.map((n) => [n.id, n]));
  // What the library links, not what only builds or tests it.
  const linked = (dep) => dep.dep_kinds.some((kind) => kind.kind === null);
  const pending = [metadata.resolve.root];
  const seen = new Set();
  while (pending.length > 0) {
    const id = pending.pop();
    if (seen.has(id)) continue;
    seen.add(id);
    for (const dep of nodes.get(id).deps) if (linked(dep)) pending.push(dep.pkg);
  }
  seen.delete(metadata.resolve.root);
  for (const id of seen) {
    const p = packages.get(id);
    crates.set(`${p.name} ${p.version}`, p);
  }
}

// The text of a licence a crate only names, for crates that ship no licence file.
const standardText = (id) => readFileSync(join('tool', 'license-texts', `${id}.txt`), 'utf8').trim();

const isLicenceFile = (name) => /^(licen[cs]e|copying|notice)/i.test(name);
const byText = new Map();
for (const [name, crate] of [...crates].sort(([a], [b]) => a.localeCompare(b))) {
  const dir = dirname(crate.manifest_path);
  const files = readdirSync(dir).filter(isLicenceFile).sort();
  const texts = files.map((file) => readFileSync(join(dir, file), 'utf8').trim());
  if (crate.license_file) texts.push(readFileSync(join(dir, crate.license_file), 'utf8').trim());
  let text;
  if (texts.length > 0) {
    text = [...new Set(texts)].join('\n\n');
  } else {
    // An expression such as "MIT OR Apache-2.0": the first licence it offers.
    const id = crate.license.split(/\s+OR\s+|\//)[0].trim();
    const authors = crate.authors.length > 0 ? crate.authors.join(', ') : `the ${crate.name} authors`;
    const notice = id === 'MIT' ? `Copyright (c) ${authors}\n\n` : '';
    text = `Licensed under ${crate.license}, used here under ${id}.\n\n${notice}${standardText(id)}`;
  }
  const entry = byText.get(text) ?? { packages: [], text };
  entry.packages.push(name);
  byText.set(text, entry);
}

writeFileSync('assets/rust_licenses.json', `${JSON.stringify([...byText.values()])}\n`);
console.log(`${crates.size} crates, ${byText.size} licence texts`);
