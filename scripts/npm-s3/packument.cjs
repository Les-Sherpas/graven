// Pure functions behind npm-s3-publish.mjs: object keys, tarball URLs and the packument (the
// document npm reads at /@scope/name). CommonJS so the .mjs script can import it directly.
// Copied from sherpas-toolbox scripts/npm-s3/packument.cjs (PR #1563) so the two registries agree.
'use strict';

const SCOPE = '@les-sherpas';

/** `graven`, `@les-sherpas/graven` or `@Les-Sherpas/Graven` → `@les-sherpas/graven`. */
function normalizeName(input) {
  const name = String(input || '').toLowerCase();
  const full = name.startsWith('@') ? name : `${SCOPE}/${name}`;
  if (!/^@les-sherpas\/[a-z0-9][a-z0-9._-]*$/.test(full)) {
    throw new Error(`not a ${SCOPE} package name: ${JSON.stringify(input)}`);
  }
  return full;
}

/** npm's tarball file name: the unscoped name and the version. */
function tarballFile(name, version) {
  return `${name.split('/')[1]}-${version}.tgz`;
}

function tarballKey(name, version) {
  return `${name}/-/${tarballFile(name, version)}`;
}

function packumentKey(name) {
  return `${name}/index.json`;
}

function tarballUrl(registryUrl, name, version) {
  return `${registryUrl.replace(/\/+$/, '')}/${tarballKey(name, version)}`;
}

/**
 * npm refuses a dist-tag that is a valid semver range (`1`, `v2`, `1.x`): its name would be read as a
 * version. `latest` and `beta` pass.
 */
function assertDistTag(tag) {
  if (!/^[a-z][a-z0-9._-]*$/i.test(tag) || /^v?\d/i.test(tag)) {
    throw new Error(`invalid dist-tag: ${JSON.stringify(tag)}`);
  }
}

/** The version document npm stores: the published package.json, plus `_id` and `dist`. */
function versionManifest(manifest, dist, tooling) {
  // eslint-disable-next-line no-unused-vars
  const { readme, readmeFilename, ...fields } = manifest;
  return {
    ...fields,
    _id: `${manifest.name}@${manifest.version}`,
    ...(tooling && tooling.nodeVersion
      ? { _nodeVersion: tooling.nodeVersion }
      : {}),
    ...(tooling && tooling.npmVersion
      ? { _npmVersion: tooling.npmVersion }
      : {}),
    dist,
  };
}

function emptyPackument(name) {
  return { _id: name, name, 'dist-tags': {}, versions: {}, time: {} };
}

/**
 * True when `a` outranks `b` under semver, enough to keep a dist-tag from moving backwards: dotted
 * numeric releases, then a prerelease below its own release, with semver's identifier rules
 * (numeric identifiers compared numerically and below alphanumeric ones, fewer identifiers lower).
 */
function isHigherVersion(a, b) {
  const parse = (v) => {
    const [release, pre] = String(v).split('-');
    return {
      release: release.split('.').map(Number),
      pre: pre === undefined ? null : pre.split('.'),
    };
  };
  const x = parse(a);
  const y = parse(b);
  for (let i = 0; i < Math.max(x.release.length, y.release.length); i += 1) {
    const dx = x.release[i] ?? 0;
    const dy = y.release[i] ?? 0;
    if (dx !== dy) return dx > dy;
  }
  if (x.pre === null || y.pre === null) return x.pre === null && y.pre !== null;
  for (let i = 0; i < Math.max(x.pre.length, y.pre.length); i += 1) {
    const px = x.pre[i];
    const py = y.pre[i];
    if (px === undefined) return false;
    if (py === undefined) return true;
    const numericX = /^\d+$/.test(px);
    const numericY = /^\d+$/.test(py);
    if (numericX && numericY) {
      if (Number(px) !== Number(py)) return Number(px) > Number(py);
    } else if (numericX !== numericY) {
      return !numericX;
    } else if (px !== py) {
      return px > py;
    }
  }
  return false;
}

/** Sets `tag` on `version`, never moving an existing tag backwards. */
function withTag(tags, tag, version) {
  const current = (tags || {})[tag];
  if (current && !isHigherVersion(version, current)) return { ...(tags || {}) };
  return { ...(tags || {}), [tag]: version };
}

/**
 * Adds one version to a packument (`existing` is null on the first publish). Refuses a version that is
 * already there: a published version is immutable. Returns a new object; `existing` is not modified.
 */
function addVersion(existing, { manifest, dist, tag, now, tooling }) {
  assertDistTag(tag);
  const base = existing || emptyPackument(manifest.name);
  if (base.name !== manifest.name) {
    throw new Error(
      `packument is for ${base.name}, the manifest for ${manifest.name}`
    );
  }
  if (base.versions && base.versions[manifest.version]) {
    throw new Error(
      `${manifest.name}@${manifest.version} is already published`
    );
  }
  const stamp = now.toISOString();
  const time = { ...(base.time || {}) };
  return {
    ...base,
    description: manifest.description ?? base.description,
    'dist-tags': withTag(base['dist-tags'], tag, manifest.version),
    versions: {
      ...(base.versions || {}),
      [manifest.version]: versionManifest(manifest, dist, tooling),
    },
    time: {
      ...time,
      created: time.created || stamp,
      modified: stamp,
      [manifest.version]: stamp,
    },
  };
}

module.exports = {
  normalizeName,
  tarballFile,
  tarballKey,
  packumentKey,
  tarballUrl,
  assertDistTag,
  versionManifest,
  addVersion,
  isHigherVersion,
};
