// Exercise the same entry point as the required DCO job, including full-history checks and
// rejection of unsigned or mismatched-email commits.
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, test } from '../../fixtures/index.ts';
import { REPO_ROOT } from '../../support/paths.ts';

const checker = join(REPO_ROOT, '.github', 'scripts', 'dco-check.sh');

function repo(cwd: string, env: NodeJS.ProcessEnv) {
  const options = { cwd, env, encoding: 'utf8' as const, maxBuffer: 64 * 1024 * 1024 };
  function git(...args: string[]) {
    const result = spawnSync('git', args, options);
    expect(result.status, result.stderr).toBe(0);
    return result.stdout.trim();
  }
  function check(status: number, ...revisions: string[]) {
    const result = spawnSync(checker, revisions, options);
    expect(result.status, result.stderr + result.stdout.slice(-500)).toBe(status);
    return result.stdout;
  }
  return { git, check };
}

const project = repo(REPO_ROOT, process.env);

test('DCO checks every non-merge commit in HEAD with native Signed-off-by trailers', () => {
  const count = project.git('rev-list', '--count', '--no-merges', 'HEAD');
  const output = project.check(0, 'HEAD');
  expect(output).toContain(`checked ${count} commit(s): every one is signed off`);
});

function temporaryRepo(run: (local: ReturnType<typeof repo>, dir: string) => void) {
  const dir = mkdtempSync(join(tmpdir(), 'durabo-dco-'));
  try {
    const local = repo(dir, {
      PATH: process.env.PATH,
      GIT_CONFIG_NOSYSTEM: '1',
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_AUTHOR_NAME: 'Test Author',
      GIT_AUTHOR_EMAIL: 'author@example.org',
      GIT_COMMITTER_NAME: 'Test Author',
      GIT_COMMITTER_EMAIL: 'author@example.org',
    });
    local.git('init', '-q', '-b', 'main');
    local.git('commit', '-qs', '--allow-empty', '-m', 'chore: signed base');
    run(local, dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('DCO rejects unsigned commits and sign-offs with a different email', () => {
  temporaryRepo(({ git, check }) => {
    const base = git('rev-parse', 'HEAD');
    expect(check(0, 'HEAD')).toContain('checked 1 commit(s): every one is signed off');

    git('commit', '-q', '--allow-empty', '-m', 'chore: unsigned contribution');
    expect(check(1, base, 'HEAD')).toContain('::error title=Missing DCO sign-off::');
    expect(check(1, base, 'HEAD')).toContain('chore: unsigned contribution');

    git('reset', '--hard', '-q', base);
    git('commit', '-q', '--allow-empty', '-m', 'chore: wrong email', '-m', 'Signed-off-by: Test Author <other@example.org>');
    expect(check(1, base, 'HEAD')).toContain('chore: wrong email');

    git('reset', '--hard', '-q', base);
    git('commit', '-qs', '--allow-empty', '-m', 'chore: signed contribution');
    expect(check(0, base, 'HEAD')).toContain('checked 1 commit(s): every one is signed off');
  });
});

test('DCO --github checks pull_request and push ranges and falls back to full history when base is missing', () => {
  temporaryRepo(({ git }, dir) => {
    const base = git('rev-parse', 'HEAD');
    git('commit', '-qs', '--allow-empty', '-m', 'chore: signed second');
    const head = git('rev-parse', 'HEAD');

    const runGithub = (extra: Record<string, string>) => {
      const result = spawnSync(checker, ['--github'], {
        cwd: dir,
        env: { PATH: process.env.PATH, ...extra },
        encoding: 'utf8',
      });
      expect(result.status, result.stderr + result.stdout).toBe(0);
      return result.stdout;
    };

    expect(
      runGithub({
        GITHUB_EVENT_NAME: 'pull_request',
        GITHUB_SHA: head,
        PR_BASE: base,
        PR_HEAD: head,
        DEFAULT_BRANCH: 'main',
      }),
    ).toContain('checked 1 commit(s): every one is signed off');

    expect(
      runGithub({
        GITHUB_EVENT_NAME: 'push',
        GITHUB_SHA: head,
        PUSH_BEFORE: '0000000000000000000000000000000000000000',
        PUSH_AFTER: head,
        GITHUB_REF_TYPE: 'branch',
        GITHUB_REF_NAME: 'main',
        DEFAULT_BRANCH: 'main',
      }),
    ).toContain('checked 2 commit(s): every one is signed off');
  });
});
