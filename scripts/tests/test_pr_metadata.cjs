// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { findChanges, applyToPulls, welcome, updateClosedLabels, syncIssueLabels } = require('../pr_metadata.cjs');

const repo = { owner: 'upstream', repo: 'repo' };
const context = { repo, runId: 42 };
const origin = '2026-01-01T00:00:00Z';
const openedAt = '2026-01-01T00:04:00Z';
const firstScan = '2026-01-01T00:07:00Z';
const closedAt = '2026-01-01T00:14:00Z';
const secondScan = '2026-01-01T00:22:00Z';

function forkPR(overrides = {}) {
  return {
    number: 7, pull_request: {}, state: 'open', user: { login: 'contributor' }, base: { ref: 'main', repo },
    head: { ref: 'topic', repo: { full_name: 'contributor/repo', fork: true } },
    mergeable: false, mergeable_state: 'dirty', merged_at: null, closed_at: null,
    created_at: openedAt, updated_at: openedAt, body: 'Fixes #12', labels: [], ...overrides,
  };
}

function api(pr, workflowCreatedAt = origin) {
  const comments = [];
  const writes = [];
  const queriedSince = [];
  const runs = { now: firstScan, schedule: [], workflow_run: [] };
  const pages = [[pr]];
  const issues = { 12: { labels: [{ name: 'cli' }, { name: 'good first issue' }, { name: 'help wanted' }] } };
  const rest = {
    actions: {
      getWorkflowRun: async () => ({ data: { workflow_id: 15, created_at: runs.now, head_branch: 'main' } }),
      getWorkflow: async () => ({ data: { created_at: workflowCreatedAt } }),
      listWorkflowRuns: async ({ event, branch, status }) => {
        assert.equal(branch, 'main');
        assert.equal(status, 'success');
        return { data: { workflow_runs: runs[event] } };
      },
    },
    pulls: { get: async ({ pull_number }) => {
      assert.equal(pull_number, pr.number);
      return { data: pr };
    } },
    users: { getAuthenticated: async () => ({ data: { id: 2 } }) },
    issues: {
      listForRepo() {},
      listComments() {},
      get: async ({ issue_number }) => {
        const issue = issues[issue_number];
        if (!issue) throw Object.assign(new Error('missing issue'), { status: 404 });
        if (issue instanceof Error) throw issue;
        return { data: issue };
      },
      createComment: async ({ issue_number, body }) => {
        assert.equal(issue_number, pr.number);
        comments.push({ user: { id: 2 }, body });
        writes.push('comment');
      },
      addLabels: async ({ issue_number, labels }) => {
        assert.equal(issue_number, pr.number);
        for (const name of labels) {
          if (!pr.labels.some(label => label.name === name)) pr.labels.push({ name });
        }
        writes.push(['add', labels]);
      },
      removeLabel: async ({ issue_number, name }) => {
        assert.equal(issue_number, pr.number);
        pr.labels = pr.labels.filter(label => label.name !== name);
        writes.push(['remove', name]);
      },
    },
  };
  const paginate = async (method, { issue_number }) => {
    assert.equal(method, rest.issues.listComments);
    assert.equal(issue_number, pr.number);
    return comments;
  };
  paginate.iterator = async function* (method, params) {
    assert.equal(method, rest.issues.listForRepo);
    queriedSince.push(params.since);
    assert.deepEqual(params, { ...repo, state: 'all', sort: 'created', direction: 'asc', per_page: 100, since: params.since });
    for (const data of pages) yield { data };
  };
  return { rest, paginate, runs, pages, comments, writes, issues, queriedSince };
}

async function scan(client) {
  const changes = await findChanges(client, context);
  for (const number of changes.opened) {
    await welcome(client, repo, number);
    await syncIssueLabels(client, repo, number);
  }
  for (const number of changes.closed) await updateClosedLabels(client, repo, number);
  return changes;
}

test('scheduled scans welcome a conflicted fork PR and clean up after it closes unmerged without a PR run', async () => {
  const pr = forkPR();
  const client = api(pr);
  assert.deepEqual(await scan(client), { opened: [7], closed: [] });
  assert.match(client.comments[0].body, /@contributor/);
  assert.deepEqual(pr.labels.map(l => l.name).sort(), ['auto merge', 'cli', 'ready to review', 'waiting-review']);

  // Replay a failed run before the checkpoint advances.
  const priorWrites = client.writes.length;
  await scan(client);
  assert.equal(client.comments.length, 1);
  assert.equal(client.writes.length, priorWrites);

  Object.assign(pr, { state: 'closed', closed_at: closedAt, updated_at: closedAt });
  client.runs.schedule = [{ created_at: firstScan }];
  client.runs.now = secondScan;
  assert.deepEqual(await scan(client), { opened: [], closed: [7] });
  assert.equal(pr.merged_at, null);
  assert.equal(pr.mergeable, false);
  assert.deepEqual(pr.labels.map(l => l.name).sort(), ['approved', 'auto merge', 'cli']);
  const closedWrites = client.writes.length;
  await scan(client);
  assert.equal(client.writes.length, closedWrites);
});

test('a PR that opens and closes between scans receives its welcome, issue labels and closed status', async () => {
  const pr = forkPR({ state: 'closed', closed_at: closedAt, updated_at: closedAt });
  const client = api(pr);
  client.runs.now = secondScan;
  assert.deepEqual(await scan(client), { opened: [7], closed: [7] });
  assert.equal(client.comments.length, 1);
  assert.deepEqual(pr.labels.map(l => l.name).sort(), ['approved', 'cli']);
});

test('scan pages from the last successful wakeup and ignores unrelated edits and later lifecycle events', async () => {
  const changed = forkPR({ number: 8, created_at: origin, closed_at: closedAt, updated_at: closedAt });
  const client = api(changed);
  client.runs.schedule = [{ created_at: origin }];
  client.runs.workflow_run = [{ created_at: firstScan }];
  client.runs.now = secondScan;
  client.pages.splice(0, 1,
    [forkPR({ number: 9, created_at: '2026-01-02T00:00:00Z', updated_at: '2026-01-02T00:00:00Z' })],
    [forkPR({ number: 10, created_at: origin, updated_at: secondScan }), changed],
    [changed, { number: 11, created_at: closedAt, closed_at: closedAt }],
  );
  assert.deepEqual(await findChanges(client, context), { opened: [], closed: [8] });
});

test('a delayed scan still discovers a closure from a previous day', async () => {
  const pr = forkPR({ state: 'closed', closed_at: closedAt, updated_at: closedAt });
  const client = api(pr);
  client.runs.schedule = [{ created_at: firstScan }];
  client.runs.now = '2026-01-03T00:00:00Z';
  assert.deepEqual(await findChanges(client, context), { opened: [], closed: [7] });
});

test('an offset workflow creation time covers the first scan and the next checkpoint', async () => {
  const pr = forkPR({
    state: 'closed', created_at: '2026-12-08T15:16:00Z', closed_at: '2026-12-08T10:21:00-05:00',
  });
  const client = api(pr, '2026-12-08T23:15:00.000+08:00');
  client.runs.now = '2026-12-08T15:22:00Z';
  assert.deepEqual(await scan(client), { opened: [7], closed: [7] });
  assert.equal(client.comments.length, 1);
  assert.deepEqual(pr.labels.map(l => l.name).sort(), ['approved', 'cli']);

  client.runs.schedule = [{ created_at: client.runs.now }];
  client.runs.now = '2026-12-08T15:37:00Z';
  client.pages[0].push(forkPR({ number: 8, created_at: '2026-12-09T00:26:00+09:00' }));
  assert.deepEqual(await findChanges(client, context), { opened: [8], closed: [] });
  assert.deepEqual(client.queriedSince, ['2026-12-08T15:14:59Z', '2026-12-08T15:21:59Z']);
});

test('mixed-offset wakeups select the latest instant and keep both fractional window edges inclusive', async () => {
  const client = api(forkPR({
    created_at: '2026-12-08T15:22:00.499Z', closed_at: '2026-12-08T16:23:00.250+01:00',
  }));
  client.runs.schedule = [{ created_at: '2026-12-08T23:15:00.500+08:00' }];
  client.runs.workflow_run = [{ created_at: '2026-12-08T10:22:00.500-05:00' }];
  client.runs.now = '2026-12-09T00:23:00.250+09:00';
  client.pages[0].push(forkPR({
    number: 8, created_at: '2026-12-08T09:22:00.500-06:00', closed_at: '2026-12-08T15:23:00.251Z',
  }));
  assert.deepEqual(await findChanges(client, context), { opened: [8], closed: [7] });
  assert.deepEqual(client.queriedSince, ['2026-12-08T15:21:59Z']);
});

test('an unreadable timestamp fails the scan so that its checkpoint cannot advance', async () => {
  const client = api(forkPR({ closed_at: 'invalid' }));
  await assert.rejects(findChanges(client, context), /Invalid GitHub timestamp/);
});

test('a change in the checkpoint second is included and an older run cannot replay later work', async () => {
  const client = api(forkPR({ created_at: firstScan, updated_at: firstScan }));
  client.runs.schedule = [{ created_at: firstScan }];
  assert.deepEqual(await findChanges(client, context), { opened: [7], closed: [] });
  client.runs.schedule = [{ created_at: secondScan }];
  assert.deepEqual(await findChanges(client, context), { opened: [], closed: [] });
});

test('a reopened PR avoids stale closure writes and non-main PRs only inherit issue labels', async () => {
  const pr = forkPR({ base: { ref: 'release', repo } });
  const client = api(pr);
  await updateClosedLabels(client, repo, 7);
  await scan(client);
  assert.deepEqual(client.writes, [['add', ['cli']]]);
});

test('only linked issues contribute labels and a contributor cannot impersonate the welcome bot', async () => {
  const pr = forkPR({ body: 'Fixes #11, closes #12, resolves #12, fixes #13.' });
  const client = api(pr);
  client.issues[13] = { pull_request: {}, labels: [{ name: 'unrelated' }] };
  client.comments.push({ user: { id: 3 }, body: '🔊@contributor 🚀Thanks for your contribution🎉！' });
  await scan(client);
  assert.equal(client.comments.length, 2);
  assert.deepEqual(pr.labels.map(l => l.name).sort(), ['auto merge', 'cli', 'ready to review', 'waiting-review']);
});

test('a deleted issue does not block labels from other issues linked to the same PR', async () => {
  const pr = forkPR({ body: 'Fixes #11, closes #12' });
  const client = api(pr);
  client.issues[11] = Object.assign(new Error('This issue was deleted'), { status: 410 });
  await syncIssueLabels(client, repo, pr.number);
  assert.deepEqual(client.writes, [['add', ['cli']]]);
});

test('a temporary failure reading a linked issue still fails label sync for retry', async () => {
  const pr = forkPR();
  const client = api(pr);
  client.issues[12] = Object.assign(new Error('service unavailable'), { status: 503 });
  await assert.rejects(syncIssueLabels(client, repo, pr.number), { status: 503 });
});

test('failure on one PR fails the scan for retry and allows other PRs to be handled', async () => {
  const failures = [], applied = [];
  await applyToPulls([7, 8], async n => {
    if (n === 7) throw new Error('service unavailable');
    applied.push(n);
  }, { setFailed: message => failures.push(message) });
  assert.deepEqual(applied, [8]);
  assert.deepEqual(failures, ['PR #7: service unavailable']);
});
