#!/usr/bin/env node

/**
 * The compatibility table in README.md and the published `peerDependencies`
 * must state the same ranges. An update bot that raises a devDependency raises
 * the peer range of the same package with it: 0.1.0 and 0.2.0 were published
 * asking for `@aws-sdk/client-sqs` ^3.1193.0 while the table, and the CI leg
 * that tests the floor, said ^3.600.0.
 */

import fs from 'node:fs';
import path from 'node:path';

const repoRoot = process.cwd();
const manifestPath = 'packages/sqs/package.json';
/** Rows whose label is prose, and the packages they stand for. */
const proseRows = { NestJS: ['@nestjs/common', '@nestjs/core'] };
/** Peers the table must state, so that a reworded row cannot switch the check off. */
const requiredPeers = ['@aws-sdk/client-sqs', '@nestjs/common', '@nestjs/core', '@nestjs/outbox'];

const { peerDependencies } = JSON.parse(read(manifestPath));
const stated = statedRanges(read('README.md'));
const failures = requiredPeers
  .filter(name => !stated.has(name))
  .map(name => `README.md: the compatibility table has no row for ${name}`);

for (const [name, range] of stated) {
  if (peerDependencies[name] !== range) {
    failures.push(
      `${name}: README.md says \`${range}\`, ${manifestPath} publishes \`${peerDependencies[name]}\``,
    );
  }
}

if (failures.length > 0) {
  throw new Error(`Peer range check failed:\n${failures.join('\n')}`);
}

console.log(`Peer ranges OK: ${stated.size} ranges in README.md match ${manifestPath}.`);

/** The range each table row gives for a package that is a peer dependency. */
function statedRanges(markdown) {
  const ranges = new Map();
  for (const [, label, range] of markdown.matchAll(/^\| ([^|]+) \| `((?:[^`])+)` \|$/gm)) {
    for (const name of proseRows[label] ?? [label.match(/`([^`]+)`/)?.[1]]) {
      if (name in peerDependencies) {
        ranges.set(name, range.replaceAll('\\|', '|'));
      }
    }
  }
  return ranges;
}

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), 'utf8');
}
