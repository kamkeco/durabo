// Exercise the same entry point as the required DCO job, including a first push with no base.
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const checker = join(REPO_ROOT, '.github', 'scripts', 'dco-check.sh');
const certificate = 'DCO-RETROACTIVE.md';

function repo(cwd: string, env: NodeJS.ProcessEnv) {
  const options = { cwd, env, encoding: 'utf8' } as const;
  const git = (...args: string[]) => execFileSync('git', args, options).trimEnd();
  function check(status: number, ...revisions: string[]) {
    const result = spawnSync(checker, revisions, options);
    expect(result.status, result.stderr + result.stdout.slice(-500)).toBe(status);
    return result.stdout;
  }
  return { git, check };
}

const project = repo(REPO_ROOT, process.env);

test('DCO checks every non-merge in HEAD, including the 46 retroactively signed commits', () => {
  const count = project.git('rev-list', '--count', '--no-merges', 'HEAD');
  const output = project.check(0, 'HEAD');
  expect(output).toContain(`checked ${count} commit(s): every one is signed off (46 retroactively)`);
  const listed = project.git('show', `HEAD:${certificate}`).split('\n').filter((line) => line.startsWith('| `'));
  expect(listed).toHaveLength(46);
  const certified = [...output.matchAll(/^ok: ([a-f0-9]{40}) certified in DCO-RETROACTIVE\.md$/gm)].map((m) => m[1]!);
  expect(certified).toHaveLength(46);
  const rows = project.git('log', '--no-walk', '--format=| `%H` | %as | %s |', ...certified).split('\n');
  expect(rows.sort()).toEqual(listed.sort());
});

// Borrow immutable Git objects so a malformed listing can be tested against a real historical
// commit. The index, refs, new commits and checkout belong to the disposable repository.
function temporaryRepo(run: (local: ReturnType<typeof repo>, dir: string) => void) {
  const dir = mkdtempSync(join(tmpdir(), 'durabo-dco-'));
  try {
    const local = repo(dir, {
      PATH: process.env.PATH,
      GIT_CONFIG_NOSYSTEM: '1',
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_ALTERNATE_OBJECT_DIRECTORIES: project.git('rev-parse', '--path-format=absolute', '--git-path', 'objects'),
      GIT_AUTHOR_NAME: 'Test Author',
      GIT_AUTHOR_EMAIL: 'author@example.org',
      GIT_COMMITTER_NAME: 'Test Author',
      GIT_COMMITTER_EMAIL: 'author@example.org',
    });
    local.git('init', '-q', '-b', 'test');
    local.git('update-ref', 'HEAD', project.git('rev-parse', 'HEAD'));
    local.git('read-tree', 'HEAD');
    run(local, dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('DCO requires the exact commit ID in a signed table row at the requested tip', () => {
  temporaryRepo(({ git, check }, dir) => {
    const original = git('show', `HEAD:${certificate}`) + '\n';
    const sha = /^\| `([a-f0-9]{40})` \|/m.exec(original)![1]!;
    const short = git('rev-parse', '--short', sha);
    const good = git('rev-parse', 'HEAD');
    function edit(text: string) {
      writeFileSync(join(dir, certificate), text);
      git('add', certificate);
      git('commit', '-qs', '-m', 'docs: edit the table');
    }

    for (const replacement of [short, 'a' + sha + 'b']) {
      edit(original.replace(sha, replacement) + '\nSee also ' + sha + '\n');
      // Neither an exact SHA elsewhere in the text nor an uncommitted fix is a certificate.
      writeFileSync(join(dir, certificate), original);
      expect(check(1, 'HEAD')).toContain(`Missing DCO sign-off::${short} `);
    }
    check(0, good);
    edit(original);
    check(0, 'HEAD');

    git('commit', '-q', '--allow-empty', '-m', 'chore: unsigned contribution');
    const unsigned = git('rev-parse', 'HEAD');
    expect(check(1, good, 'HEAD')).toContain('chore: unsigned contribution');
    // A signed edit cannot extend this one-time remedy to a new unsigned contribution.
    const row = git('show', '-s', '--format=| `%H` | %as | %s |', unsigned);
    edit(original + '\nSigned-off-by: Test Author <author@example.org>\n' + row + '\n');
    expect(check(1, good, 'HEAD')).toContain('chore: unsigned contribution');
  });
});

test('DCO requires the author’s own sign-off on every certificate edit, even outside the range or on a merge', () => {
  temporaryRepo(({ git, check }, dir) => {
    const base = git('rev-parse', 'HEAD');
    writeFileSync(join(dir, certificate), 'changed during merge\n');
    git('add', certificate);
    const tree = git('write-tree');
    const side = git('commit-tree', git('rev-parse', 'HEAD^{tree}'), '-p', base, '-m', 'side', '-m',
      'Signed-off-by: Test Author <author@example.org>');
    const merge = git('commit-tree', tree, '-p', base, '-p', side, '-m', 'merge edits the certificate');
    expect(check(1, base, merge)).toContain(`${merge} changes ${certificate}`);

    git('commit', '-q', '-m', 'docs: wrong sign-off', '-m', 'Signed-off-by: Someone Else <author@example.org>');
    const wrong = git('rev-parse', 'HEAD');
    expect(check(1, base, 'HEAD')).toContain(`${wrong} changes ${certificate}`);
    writeFileSync(join(dir, certificate), 'unsigned edit\n');
    git('add', certificate);
    git('commit', '-q', '-m', 'docs: unsigned change');
    const unsigned = git('rev-parse', 'HEAD');
    git('commit', '-qs', '--allow-empty', '-m', 'chore: signed follow-up');
    expect(check(1, unsigned, 'HEAD')).toContain(`${unsigned} changes ${certificate}`);
  });
});
