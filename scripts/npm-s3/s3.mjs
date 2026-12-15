// S3 and CloudFront side of the npm registry npm.sherpas.com (bucket sherpas-npm behind CloudFront):
// conditional read-modify-write of a packument, idempotent tarball upload, invalidation.
// Copied from sherpas-toolbox scripts/npm-s3/s3.mjs (PR #1563) so the two registries agree.
import { createHash } from 'node:crypto';
import {
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import {
  CloudFrontClient,
  CreateInvalidationCommand,
} from '@aws-sdk/client-cloudfront';
import packument from './packument.cjs';

const { packumentKey, tarballKey } = packument;

export const REGISTRY_URL = (
  process.env.NPM_REGISTRY_URL || 'https://npm.sherpas.com'
).replace(/\/+$/, '');
export const BUCKET = process.env.NPM_BUCKET || 'sherpas-npm';
const ATTEMPTS = 5;

/** The CloudFront distribution id, refused when empty or still the Woodpecker placeholder UNSET. */
export function distributionId() {
  const id = process.env.NPM_DISTRIBUTION_ID || '';
  if (!id || id === 'UNSET') {
    throw new Error(
      'NPM_DISTRIBUTION_ID is empty or UNSET: nothing was published'
    );
  }
  return id;
}

// The bucket lives in eu-west-3; followRegionRedirects covers a different region in AWS_REGION.
const s3 = new S3Client({
  region: process.env.AWS_REGION || 'eu-west-3',
  followRegionRedirects: true,
});
const cloudfront = new CloudFrontClient({ region: 'us-east-1' });

export function digests(bytes) {
  return {
    integrity: `sha512-${createHash('sha512').update(bytes).digest('base64')}`,
    shasum: createHash('sha1').update(bytes).digest('hex'),
    md5: createHash('md5').update(bytes).digest('hex'),
  };
}

const status = (err) => err?.$metadata?.httpStatusCode;
const isMissing = (err) =>
  err?.name === 'NoSuchKey' || err?.name === 'NotFound' || status(err) === 404;

// The publish role may list only under its own prefix (an s3:prefix condition), and S3 answers a
// read of a missing key with 403 instead of 404 to a caller that cannot list the whole bucket: a 403
// is a missing object only if listing that exact key under the prefix finds nothing.
async function absent(err, key) {
  if (isMissing(err)) return true;
  if (status(err) !== 403) return false;
  let listed;
  try {
    listed = await s3.send(
      new ListObjectsV2Command({ Bucket: BUCKET, Prefix: key, MaxKeys: 1 })
    );
  } catch {
    // Cannot list (e.g. no s3:ListBucket on the prefix): keep the caller's original 403 rather
    // than replacing it with the list error, which would hide the real cause.
    return false;
  }
  return !(listed.Contents || []).some((object) => object.Key === key);
}
// 412: the ETag moved (or the object appeared); 409: a concurrent conditional write won the race.
const isConflict = (err) => status(err) === 412 || status(err) === 409;

/** The packument and its ETag, or null when the package has never been published. */
export async function readPackument(name) {
  try {
    const out = await s3.send(
      new GetObjectCommand({ Bucket: BUCKET, Key: packumentKey(name) })
    );
    return {
      doc: JSON.parse(await out.Body.transformToString()),
      etag: out.ETag,
    };
  } catch (err) {
    if (await absent(err, packumentKey(name))) return null;
    throw err;
  }
}

/**
 * Read-modify-write of the packument with S3 conditional writes: If-Match on the ETag read, or
 * If-None-Match: * when there was none. A concurrent writer makes the put fail with 412/409; the update is
 * then recomputed on the fresh document, at most ATTEMPTS times. `update` may throw to refuse.
 */
export async function updatePackument(name, update) {
  for (let attempt = 1; ; attempt += 1) {
    const current = await readPackument(name);
    const next = update(current ? current.doc : null);
    try {
      await s3.send(
        new PutObjectCommand({
          Bucket: BUCKET,
          Key: packumentKey(name),
          Body: `${JSON.stringify(next)}\n`,
          ContentType: 'application/json',
          CacheControl: 'max-age=60',
          ...(current ? { IfMatch: current.etag } : { IfNoneMatch: '*' }),
        })
      );
      return next;
    } catch (err) {
      if (!isConflict(err) || attempt >= ATTEMPTS) throw err;
      console.error(
        `${name}: index.json changed during the update, retrying (${attempt}/${ATTEMPTS})`
      );
    }
  }
}

export async function headTarball(name, version) {
  try {
    return await s3.send(
      new HeadObjectCommand({
        Bucket: BUCKET,
        Key: tarballKey(name, version),
      })
    );
  } catch (err) {
    if (await absent(err, tarballKey(name, version))) return null;
    throw err;
  }
}

/** True when the object holds exactly these bytes: same size, and the same sha1 or single-part MD5 ETag. */
export function sameTarball(head, bytes, sums) {
  if (!head || head.ContentLength !== bytes.length) return false;
  if (head.Metadata?.sha1) return head.Metadata.sha1 === sums.shasum;
  return head.ETag === `"${sums.md5}"`;
}

/**
 * Uploads a tarball once: If-None-Match: * never replaces an object that CloudFront may already cache as
 * immutable. An existing object with the same bytes (a re-run) is accepted; different bytes are refused.
 */
export async function putTarball(name, version, bytes, sums) {
  try {
    await s3.send(
      new PutObjectCommand({
        Bucket: BUCKET,
        Key: tarballKey(name, version),
        Body: bytes,
        ContentType: 'application/octet-stream',
        CacheControl: 'public, max-age=31536000, immutable',
        Metadata: { sha1: sums.shasum },
        IfNoneMatch: '*',
      })
    );
    return 'uploaded';
  } catch (err) {
    if (!isConflict(err)) throw err;
    if (sameTarball(await headTarball(name, version), bytes, sums)) {
      return 'present';
    }
    throw new Error(
      `${tarballKey(name, version)} already exists with different bytes: refusing to replace it`
    );
  }
}

export async function invalidate(name, reference) {
  const paths = [`/${name}`, `/${name}/index.json`];
  const out = await cloudfront.send(
    new CreateInvalidationCommand({
      DistributionId: distributionId(),
      InvalidationBatch: {
        CallerReference: `${reference}-${Date.now()}`,
        Paths: { Quantity: paths.length, Items: paths },
      },
    })
  );
  return out.Invalidation?.Id;
}
