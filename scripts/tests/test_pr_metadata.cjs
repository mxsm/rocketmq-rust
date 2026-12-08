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
const { resolvePullRequest, updatePullRequest, syncIssueLabels } = require('../pr_metadata.cjs');

const base = { id: 10 };
const fork = { id: 20, owner: { login: 'contributor' } };
const pr = {
  number: 7, state: 'open', base: { ref: 'main', repo: base },
  head: { ref: 'topic', repo: fork, sha: 'head' }, user: { login: 'contributor' }, labels: [],
};

function context(activity, overrides = {}) {
  return {
    repo: { owner: 'owner', repo: 'repo' },
    payload: { repository: base, workflow_run: {
      path: `.github/workflows/pr-${activity}.yml`, event: 'pull_request',
      head_sha: 'head', head_repository: fork, head_branch: 'topic', pull_requests: [], ...overrides,
    } },
  };
}

function api(current, { associated = [], byBranch = [], comments = [], issues = {} } = {}) {
  const writes = [];
  const rest = {
    pulls: { list() {}, get: async ({ pull_number }) => {
      assert.equal(pull_number, current.number);
      return { data: current };
    } },
    repos: { listPullRequestsAssociatedWithCommit() {} },
    users: { getAuthenticated: async () => ({ data: { id: 2 } }) },
    issues: {
      listComments() {},
      get: async ({ issue_number }) => {
        if (!issues[issue_number]) throw Object.assign(new Error('missing issue'), { status: 404 });
        return { data: issues[issue_number] };
      },
      createComment: async values => writes.push(['comment', values]),
      addLabels: async values => writes.push(['add', values]),
      removeLabel: async values => writes.push(['remove', values]),
    },
  };
  return { rest, writes, paginate: async (method, options) => {
    if (method === rest.issues.listComments) return comments;
    if (method === rest.pulls.list) {
      assert.equal(options.head, 'contributor:topic');
      assert.equal(options.state, 'closed');
      return byBranch;
    }
    assert.equal(method, rest.repos.listPullRequestsAssociatedWithCommit);
    assert.ok(options.commit_sha);
    return associated;
  } };
}

test('opening a fork PR resolves through GitHub even after a subsequent push', async () => {
  const current = { ...pr, head: { ...pr.head, sha: 'later' } };
  assert.equal(await resolvePullRequest(api(current, { associated: [current] }), context('opened')), current);
});

test('ambiguous PRs, foreign branches and unrelated runs leave metadata alone', async () => {
  const call = (associated, overrides = {}) =>
    resolvePullRequest(api(pr, { associated }), context('opened', overrides));
  assert.equal(await call([pr, pr]), undefined);
  assert.equal(await call([pr], { head_repository: { id: 42 } }), undefined);
  assert.equal(await call([pr], { head_branch: 'other' }), undefined);
  assert.equal(await call([pr], { event: 'push' }), undefined);
  assert.equal(await call([pr], { path: '.github/workflows/unrelated.yml' }), undefined);
  assert.equal(await call([{ ...pr, base: { repo: { id: 42 } } }]), undefined);
});

test('close runs resolve the merged commit and skip a PR that has reopened', async () => {
  const merged = { ...pr, state: 'closed', merged_at: '2026-01-01', merge_commit_sha: 'merge' };
  const run = context('closed', { head_sha: 'merge', head_repository: base, head_branch: 'main' });
  assert.equal(await resolvePullRequest(api(merged, { associated: [merged] }), run), merged);
  assert.equal(await resolvePullRequest(api(pr), context('closed', { pull_requests: [{ number: 7 }] })), undefined);
});

test('opening adds the three review labels and welcomes a main-branch contributor once', async () => {
  const client = api(pr);
  await updatePullRequest(client, context('opened'), 7);
  const [[add, labels], [comment, message]] = client.writes;
  assert.equal(add, 'add');
  assert.equal(labels.issue_number, 7);
  assert.deepEqual(labels.labels, ['ready to review', 'waiting-review', 'auto merge']);
  assert.equal(comment, 'comment');
  assert.ok(message.body.includes('@contributor'));
  const replay = api(pr, { comments: [{ body: message.body, user: { id: 2 } }] });
  await updatePullRequest(replay, context('opened'), 7);
  assert.deepEqual(replay.writes, []);
  const otherBase = api({ ...pr, base: { ...pr.base, ref: 'release' } });
  await updatePullRequest(otherBase, context('opened'), 7);
  assert.deepEqual(otherBase.writes, []);
});

test('closing an unmerged PR removes only present review labels and marks it approved', async () => {
  const current = { ...pr, state: 'closed', labels: [{ name: 'waiting-review' }, { name: 'docs' }] };
  const client = api(current, { byBranch: [current] });
  assert.equal(await resolvePullRequest(client, context('closed')), current);
  await updatePullRequest(client, context('closed'), 7);
  assert.deepEqual(client.writes.map(([action, data]) => [action, data.name || data.labels]), [
    ['remove', 'waiting-review'], ['add', ['approved']],
  ]);
});

test('linked issue labels are deduplicated and contributor-only labels stay on the issue', async () => {
  const client = api({ ...pr, body: 'Fixes #11, closes #12, fixes #13, resolves #12 and closes #14.' }, { issues: {
    12: { labels: [{ name: 'docs' }, { name: 'good first issue' }] },
    13: { labels: [{ name: 'docs' }, { name: 'help wanted' }, { name: 'cli' }] },
    14: { pull_request: {}, labels: [{ name: 'unrelated PR' }] },
  } });
  await syncIssueLabels(client, context('opened'), 7);
  assert.deepEqual(client.writes.map(([action, data]) => [action, data.issue_number, data.labels]),
    [['add', 7, ['docs', 'cli']]]);
});
