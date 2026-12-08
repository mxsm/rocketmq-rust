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

const reviewLabels = ['ready to review', 'waiting-review'];

async function findChanges(github, context) {
  const repo = context.repo;
  const { data: run } = await github.rest.actions.getWorkflowRun({ ...repo, run_id: context.runId });
  const workflow = { ...repo, workflow_id: run.workflow_id };
  // Only executions of the default branch handler may advance the scan.
  const successes = await Promise.all(['schedule', 'workflow_run'].map(async event => {
    const { data } = await github.rest.actions.listWorkflowRuns({
      ...workflow, event, branch: run.head_branch, status: 'success', per_page: 1,
    });
    return data.workflow_runs[0]?.created_at;
  }));
  let since = successes.filter(Boolean).sort().at(-1);
  if (!since) {
    const { data } = await github.rest.actions.getWorkflow(workflow);
    since = data.created_at;
  }

  if (since > run.created_at) return { opened: [], closed: [] };
  const opened = new Set();
  const closed = new Set();
  const inWindow = date => date && date >= since && date <= run.created_at;
  // The issues endpoint includes PRs. Its exclusive updated-since filter bounds
  // the scan, while creation order stays stable when a PR is edited mid-scan.
  const updatedSince = new Date(Date.parse(since) - 1000).toISOString().replace('.000Z', 'Z');
  const pages = github.paginate.iterator(github.rest.issues.listForRepo, {
    ...repo, state: 'all', since: updatedSince, sort: 'created', direction: 'asc', per_page: 100,
  });
  for await (const { data: items } of pages) {
    for (const item of items) {
      if (!item.pull_request) continue;
      if (inWindow(item.created_at)) opened.add(item.number);
      if (inWindow(item.closed_at)) closed.add(item.number);
    }
  }
  return { opened: [...opened], closed: [...closed] };
}

async function applyToPulls(numbers, apply, core) {
  for (const number of numbers) {
    try {
      await apply(number);
    } catch (error) {
      // Finish the other PRs and keep the last successful scan as the retry point.
      core.setFailed(`PR #${number}: ${error.message}`);
    }
  }
}

async function welcome(github, repo, number) {
  const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: number });
  if (pr.base.ref !== 'main') return;
  const issue = { ...repo, issue_number: number };
  const body = `🔊@${pr.user.login} 🚀Thanks for your contribution🎉！`;
  const comments = await github.paginate(github.rest.issues.listComments, { ...issue, per_page: 100 });
  const previous = comments.filter(comment => comment.body?.trim() === body);
  if (previous.length) {
    const { data: bot } = await github.rest.users.getAuthenticated();
    if (previous.some(comment => comment.user.id === bot.id)) return;
  }
  if (pr.state === 'open') {
    await github.rest.issues.addLabels({ ...issue, labels: [...reviewLabels, 'auto merge'] });
  }
  await github.rest.issues.createComment({ ...issue, body });
}

async function updateClosedLabels(github, repo, number) {
  const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: number });
  if (pr.state !== 'closed') return;
  const issue = { ...repo, issue_number: number };
  for (const { name } of pr.labels) {
    if (reviewLabels.includes(name)) await github.rest.issues.removeLabel({ ...issue, name });
  }
  if (!pr.labels.some(label => label.name === 'approved')) {
    await github.rest.issues.addLabels({ ...issue, labels: ['approved'] });
  }
}

async function syncIssueLabels(github, repo, number) {
  const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: number });
  const existing = new Set(pr.labels.map(label => label.name));
  const matches = (pr.body || '').matchAll(/\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s*:?\s+#(\d+)\b/gi);
  const labels = new Set();
  for (const issue_number of new Set(Array.from(matches, match => Number(match[1])))) {
    if (!Number.isSafeInteger(issue_number) || issue_number < 1) continue;
    let issue;
    try {
      ({ data: issue } = await github.rest.issues.get({ ...repo, issue_number }));
    } catch (error) {
      if (error.status === 404) continue;
      throw error;
    }
    if (issue.pull_request) continue;
    for (const { name } of issue.labels) {
      if (name !== 'good first issue' && name !== 'help wanted' && !existing.has(name)) labels.add(name);
    }
  }
  if (labels.size) {
    await github.rest.issues.addLabels({ ...repo, issue_number: number, labels: [...labels] });
  }
}

module.exports = { findChanges, applyToPulls, welcome, updateClosedLabels, syncIssueLabels };
