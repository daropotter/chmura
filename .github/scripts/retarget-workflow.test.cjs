const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const workflow = fs.readFileSync(
  path.join(__dirname, '..', 'workflows', 'retarget.yml'),
  'utf8',
);

test('triggers on pull_request, not pull_request_target', () => {
  // GitHub blocks pull_request_target by default on public repositories.
  assert.doesNotMatch(workflow, /^\s*pull_request_target:/m);
  assert.match(workflow, /^\s*pull_request:\s*$/m);
});

test('checks out the trusted default branch, never the triggering PR', () => {
  assert.doesNotMatch(workflow, /ref:\s*\$\{\{\s*github\.workflow_sha\s*\}\}/);
  assert.match(workflow, /ref:\s*\$\{\{\s*github\.event\.repository\.default_branch\s*\}\}/);
});
