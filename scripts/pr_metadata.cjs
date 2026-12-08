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

const opened = '.github/workflows/pr-opened.yml';
const closed = '.github/workflows/pr-closed.yml';
const reviewLabels = ['ready to review', 'waiting-review'];

async function resolvePullRequest(github, context) {
  const run = context.payload.workflow_run;
  if (run.event !== 'pull_request' || ![opened, closed].includes(run.path)) return;
  const state = run.path === opened ? 'open' : 'closed';
  const { owner, repo } = context.repo;
  let candidates = run.pull_requests || [];
  if (!candidates.length) {
    // Fork runs often omit the PR number. Only accept an unambiguous association
    // from GitHub, including a closed PR whose run points at its merge commit.
    const associated = await github.paginate(github.rest.repos.listPullRequestsAssociatedWithCommit, {
      owner, repo, commit_sha: run.head_sha, per_page: 100,
    });
    candidates = associated.filter(pr => {
      if (pr.base.repo.id !== context.payload.repository.id || pr.state !== state) return false;
      const sameBranch = run.head_repository?.id && pr.head.repo?.id === run.head_repository.id &&
        pr.head.ref === run.head_branch;
      // A push after opening can advance the head before the notification runs.
      return sameBranch ||
        (state === 'closed' && pr.merged_at && pr.merge_commit_sha === run.head_sha &&
         run.head_repository?.id === pr.base.repo.id && run.head_branch === pr.base.ref);
    });
    // The commit endpoint can omit closed, unmerged PRs. The pulls endpoint
    // also retains those PRs after the contributor deletes their branch.
    if (!candidates.length && state === 'closed' && run.head_repository?.owner?.login && run.head_branch) {
      const byBranch = await github.paginate(github.rest.pulls.list, {
        owner, repo, state, head: `${run.head_repository.owner.login}:${run.head_branch}`, per_page: 100,
      });
      candidates = byBranch.filter(pr => pr.head.repo?.id === run.head_repository.id &&
        pr.head.ref === run.head_branch && pr.head.sha === run.head_sha);
    }
  }
  if (candidates.length !== 1) return;
  const { data: pr } = await github.rest.pulls.get({ owner, repo, pull_number: candidates[0].number });
  if (pr.base.repo.id === context.payload.repository.id && pr.state === state) return pr;
}

async function updatePullRequest(github, context, number) {
  const { data: pr } = await github.rest.pulls.get({ ...context.repo, pull_number: number });
  const issue = { ...context.repo, issue_number: number };
  if (context.payload.workflow_run.path === closed && pr.state === 'closed') {
    for (const { name } of pr.labels) {
      if (reviewLabels.includes(name)) await github.rest.issues.removeLabel({ ...issue, name });
    }
    await github.rest.issues.addLabels({ ...issue, labels: ['approved'] });
    return;
  }
  if (context.payload.workflow_run.path !== opened || pr.state !== 'open' || pr.base.ref !== 'main') return;
  const body = `🔊@${pr.user.login} 🚀Thanks for your contribution🎉！`;
  const comments = await github.paginate(github.rest.issues.listComments, { ...issue, per_page: 100 });
  const previous = comments.filter(comment => comment.body?.trim() === body);
  if (previous.length) {
    const { data: bot } = await github.rest.users.getAuthenticated();
    if (previous.some(comment => comment.user.id === bot.id)) return;
  }
  await github.rest.issues.addLabels({ ...issue, labels: [...reviewLabels, 'auto merge'] });
  await github.rest.issues.createComment({ ...issue, body });
}

async function syncIssueLabels(github, context, number) {
  const { data: pr } = await github.rest.pulls.get({ ...context.repo, pull_number: number });
  if (pr.state !== 'open') return;
  const matches = (pr.body || '').matchAll(/\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)\b/gi);
  const labels = new Set();
  for (const issue_number of new Set(Array.from(matches, match => Number(match[1])))) {
    if (!Number.isSafeInteger(issue_number) || issue_number < 1) continue;
    let issue;
    try {
      ({ data: issue } = await github.rest.issues.get({ ...context.repo, issue_number }));
    } catch (error) {
      if (error.status === 404) continue;
      throw error;
    }
    if (issue.pull_request) continue;
    for (const { name } of issue.labels) {
      if (name !== 'good first issue' && name !== 'help wanted') labels.add(name);
    }
  }
  if (labels.size) {
    await github.rest.issues.addLabels({ ...context.repo, issue_number: number, labels: [...labels] });
  }
}

module.exports = { resolvePullRequest, updatePullRequest, syncIssueLabels };
