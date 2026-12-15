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
import { parseArgs } from 'node:util';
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

const { addVersion, assertDistTag, normalizeName, tarballUrl } = packument;

const USAGE = `Usage: bun scripts/npm-s3-publish.mjs [--tag <dist-tag>] [--dry-run]

Publishes the package in the current directory to ${REGISTRY_URL}: bun pm pack, skip a version
already in its index.json, upload the tarball, add the version to index.json (S3 conditional
write, retried on a concurrent change), point the dist-tag at it, invalidate CloudFront.

  --tag <dist-tag>       dist-tag to set (default latest)
  --dry-run              pack and print the version document; no AWS call
  -h, --help             this help

Environment: AWS credentials (the npm-publish-graven role), NPM_DISTRIBUTION_ID (CloudFront
distribution of npm.sherpas.com), CHANGESETS_OUTPUT (changesets/action tags file, optional),
NPM_BUCKET (default sherpas-npm), NPM_REGISTRY_URL (default https://npm.sherpas.com).`;

const { values } = parseArgs({
  options: {
    tag: { type: 'string', default: 'latest' },
    'dry-run': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
});

if (values.help) {
  console.log(USAGE);
  process.exit(0);
}

const tag = values.tag;
assertDistTag(tag);
const manifest = JSON.parse(readFileSync('package.json', 'utf8'));
const name = normalizeName(manifest.name);
if (name !== manifest.name) {
  throw new Error(`package.json name ${manifest.name} is not ${name}`);
}

const { version } = manifest;
if (!values['dry-run']) {
  distributionId();
  // Checked before any upload; updatePackument checks it again against the document it writes.
  const current = await readPackument(name);
  if (current?.doc.versions?.[version]) {
    console.log(`${name}@${version} already published`);
    process.exit(0);
  }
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

  if (values['dry-run']) {
    const doc = addVersion(null, {
      manifest: packed,
      dist,
      tag,
      now: new Date(),
      tooling,
    });
    console.log(JSON.stringify(doc.versions[version], null, 2));
  } else {
    console.log(
      `${name}@${version}: tarball ${await putTarball(name, version, bytes, sums)}`
    );
    await updatePackument(name, (doc) =>
      addVersion(doc, { manifest: packed, dist, tag, now: new Date(), tooling })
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
      `${name}@${version} published to ${REGISTRY_URL} as ${tag} (invalidation ${invalidation ?? 'none'})`
    );
  }
} finally {
  rmSync(work, { recursive: true, force: true });
}
