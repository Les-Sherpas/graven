#!/usr/bin/env bun
/**
 * Publishes every workspace package in dependency order to the private registry
 * https://npm.sherpas.com, by running scripts/npm-s3-publish.mjs in each package directory. The
 * registry is a static S3 bucket behind CloudFront: `bun publish` cannot reach it, and a version
 * already present is skipped rather than republished.
 *
 * Under changesets/action, each package actually published is reported as a `git-tag` line in the
 * NDJSON file named by `CHANGESETS_OUTPUT`; the action creates tags and GitHub releases only from
 * that file.
 */
import { packages } from "./packages.js";

const script = `${import.meta.dir}/npm-s3-publish.mjs`;

// Stop at the first failure: the packages are published in dependency order, so a dependent
// published after its sibling failed would pin a version the registry does not have.
for (const { name } of packages) {
  const dir = `${import.meta.dir}/../packages/${name}`;
  const proc = Bun.spawn(["bun", script], {
    cwd: dir,
    stdout: "inherit",
    stderr: "inherit",
  });
  if ((await proc.exited) !== 0) {
    console.error(`${name}: publish failed`);
    process.exit(1);
  }
}
