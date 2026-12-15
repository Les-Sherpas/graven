#!/usr/bin/env bun
// Publishes the package in the current directory to the private npm registry https://npm.sherpas.com
// (bucket sherpas-npm behind CloudFront). Called by scripts/publish.ts, once per package, with the
// AWS credentials of the role npm-publish-graven.
//
// `bun pm pack`, not `npm pack`: this is a Bun workspace, and npm ships `workspace:*` verbatim
// instead of the sibling's version.
import { execFileSync } from 'node:child_process';
import { appendFileSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import packument from './npm-s3/packument.cjs';
import {
  REGISTRY_URL,
  digests,
  distributionId,
  invalidate,
  putTarball,
  readPackument,
  updatePackument,
} from './npm-s3/s3.mjs';

const { addVersion, tarballUrl } = packument;

const manifest = JSON.parse(readFileSync('package.json', 'utf8'));
const { name } = manifest;
if (!/^@les-sherpas\/[a-z0-9][a-z0-9._-]*$/.test(name)) {
  throw new Error(`not a @les-sherpas package name: ${JSON.stringify(name)}`);
}

const { version } = manifest;
distributionId();
// Checked before any upload; updatePackument checks it again against the document it writes.
const current = await readPackument(name);
if (current?.doc.versions?.[version]) {
  console.log(`${name}@${version} already published`);
  process.exit(0);
}

const work = mkdtempSync(join(tmpdir(), 'npm-s3-publish-'));
try {
  // bun pm pack runs the package's prepack/postpack scripts and rewrites `workspace:*` siblings to
  // the workspace version. It prints the tarball name, so stdout goes to stderr and the tarball is
  // found by extension instead.
  execFileSync('bun', ['pm', 'pack', '--destination', work], {
    stdio: ['ignore', process.stderr, 'inherit'],
  });
  const files = readdirSync(work);
  if (files.length !== 1 || !files[0].endsWith('.tgz')) {
    throw new Error(`bun pm pack produced ${files.join(', ')}, expected one .tgz`);
  }
  const tarball = join(work, files[0]);
  const bytes = readFileSync(tarball);
  // The packument records what the tarball holds, not the source manifest: `bun pm pack` rewrites
  // `workspace:*` sibling dependencies to the workspace version, and a packument still saying
  // `workspace:*` would make every `npm install @les-sherpas/*` fail.
  const packed = JSON.parse(
    execFileSync('tar', ['-xzOf', tarball, 'package/package.json'], {
      encoding: 'utf8',
    })
  );
  if (packed.name !== name || packed.version !== version) {
    throw new Error(
      `packed manifest is ${packed.name}@${packed.version}, expected ${name}@${version}`
    );
  }
  const sums = digests(bytes);
  const dist = {
    tarball: tarballUrl(REGISTRY_URL, name, version),
    integrity: sums.integrity,
    shasum: sums.shasum,
  };
  const tooling = { nodeVersion: process.versions.node };

  console.log(
    `${name}@${version}: tarball ${await putTarball(name, version, bytes, sums)}`
  );
  await updatePackument(name, (doc) =>
    addVersion(doc, { manifest: packed, dist, tag: 'latest', now: new Date(), tooling })
  );
  // The version is now in index.json. Record the git-tag line before anything else can fail, so a
  // later failure cannot lose the tag on the re-run that finds the version already published.
  // changesets/action turns each git-tag line into a git tag and a GitHub release.
  if (process.env.CHANGESETS_OUTPUT) {
    appendFileSync(
      process.env.CHANGESETS_OUTPUT,
      `${JSON.stringify({ type: 'git-tag', tag: `${name}@${version}`, packageName: name })}\n`
    );
  }
  // Invalidation is best-effort: index.json carries Cache-Control: max-age=60, so a failure only
  // delays visibility, never blocks the publish.
  let invalidation;
  try {
    invalidation = await invalidate(name, `${name}@${version}`);
  } catch (err) {
    console.error(
      `${name}@${version}: invalidation failed (${err?.message ?? err})`
    );
  }
  console.log(
    `${name}@${version} published to ${REGISTRY_URL} as latest (invalidation ${invalidation ?? 'none'})`
  );
} finally {
  rmSync(work, { recursive: true, force: true });
}
