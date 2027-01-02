// Picks the next version number and gets the files ready for it.
// Run it from frontend/ with `npm run release`.
//
// The number comes from the commits since the last release:
//   feat                     1.0.0 becomes 1.1.0
//   fix, perf, refactor      1.0.0 becomes 1.0.1
//   a "!" before the colon   1.0.0 becomes 2.0.0
// Other commits, such as docs and chore, don't need a new version.
//
// To choose the number yourself: npm run release -- 2.0.0

import { execFileSync, execSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO_FOLDER = join(dirname(fileURLToPath(import.meta.url)), '..');
const FRONTEND_FOLDER = join(REPO_FOLDER, 'frontend');
const CHANGELOG = join(REPO_FOLDER, 'CHANGELOG.md');
const UNRELEASED = '## [Unreleased]';
const VERSION_PATTERN = /^\d+\.\d+\.\d+$/;
const BREAKING_PATTERN = /^\w+(\([^)]*\))?!:/;
const FEATURE_PATTERN = /^feat(\([^)]*\))?:/;
const SMALL_CHANGE_PATTERN = /^(fix|perf|refactor)(\([^)]*\))?:/;

// Runs a git command in the repo and returns what it prints
function runGit(...options) {
  return execFileSync('git', options, { cwd: REPO_FOLDER, encoding: 'utf8' }).trim();
}

// Shows a message and ends the script without changing anything more
function stop(message) {
  console.error(message);
  process.exit(1);
}

// Returns the first line of every commit since the current version's tag
function readNewCommits(current) {
  const tag = `v${current}`;

  // GitHub creates the tag, so a clone may not have it yet
  if (!runGit('tag', '--list', tag)) {
    stop(`The tag ${tag} isn't in this clone. Run "git fetch --tags" and try again.`);
  }

  return runGit('log', '--format=%s', `${tag}..HEAD`).split('\n').filter(Boolean);
}

// Returns the next version, or null when no commit needs one
function getNextVersion(current, commits) {
  const [major, minor, patch] = current.split('.').map(Number);

  // The biggest change decides the number
  if (commits.some((commit) => BREAKING_PATTERN.test(commit))) {
    return `${major + 1}.0.0`;
  }
  if (commits.some((commit) => FEATURE_PATTERN.test(commit))) {
    return `${major}.${minor + 1}.0`;
  }
  if (commits.some((commit) => SMALL_CHANGE_PATTERN.test(commit))) {
    return `${major}.${minor}.${patch + 1}`;
  }
  return null;
}

// Moves the notes under "Unreleased" to a heading with the new number and today's date
function updateChangelog(version) {
  const changelog = readFileSync(CHANGELOG, 'utf8');
  const [before, after] = changelog.split(UNRELEASED);
  if (after === undefined) {
    stop(`CHANGELOG.md has no "${UNRELEASED}" heading.`);
  }

  // Without notes, the release page on GitHub would be empty
  const notes = after.split(/^## \[/m)[0].trim();
  if (!notes) {
    stop(`Write what changed under "${UNRELEASED}" in CHANGELOG.md first.`);
  }

  // Swedish dates are written year-month-day, which is what the changelog uses
  const today = new Date().toLocaleDateString('sv-SE');
  const heading = `${UNRELEASED}\n\n## [${version}] - ${today}`;
  writeFileSync(CHANGELOG, `${before}${heading}${after}`);
}

// 1. Read the version you asked for, if any
const chosen = process.argv[2];
if (chosen && !VERSION_PATTERN.test(chosen)) {
  stop('Write the version as three numbers, such as 2.0.0.');
}

// 2. Work out the next version
const packageFile = join(FRONTEND_FOLDER, 'package.json');
const { version: current } = JSON.parse(readFileSync(packageFile, 'utf8'));
const next = chosen ?? getNextVersion(current, readNewCommits(current));
if (!next) {
  stop(`Nothing to release. EagleView stays on ${current}.`);
}
if (next === current) {
  stop(`EagleView is already on ${current}.`);
}

// 3. Update the changelog, then package.json and package-lock.json together
updateChangelog(next);
execSync(`npm version ${next} --no-git-tag-version`, { cwd: FRONTEND_FOLDER });

console.log(`${current} is now ${next}. Commit it as "chore(release): v${next}".`);
