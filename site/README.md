# The documentation site

MkDocs with the Material theme (epic E21), in its own uv project: `pyproject.toml` pins MkDocs,
Material, mkdocstrings and pymdown-extensions, and `uv.lock` locks the rest.

```sh
scripts/build-docs.sh          # from the repository root: builds into site/build
scripts/e2e.sh --workers 2 tests/docs   # the docs tests: the build, every sample, every link
```

The build is strict (any warning fails it) and offline: `uv sync --frozen` installs the locked
packages first, then MkDocs runs with uv offline. The theme uses the system's fonts, and the site
loads nothing from elsewhere: no web fonts, no analytics, no remote scripts. Nothing is published.

## Layout

| Path | What |
|---|---|
| `mkdocs.yml` | The configuration and the nav. A section joins the nav with its first page: no placeholders |
| `docs/` | The site's own pages |
| `hooks/repository.py` | Mounts files other epics own, and resolves links into the repository |

**Mounted files.** The specification (`docs/spec/`), the core contract, the CLI's reference
(`docs/cli.md`), versioning (`docs/versioning.md`) and the Python SDK's README are shown unchanged
from where they live: `MOUNTS` in the hook gives each its site path, and the build reads the file
itself, so there is no copy to drift (a copy in `docs/` fails the build). The Python API reference
is generated from the SDK's docstrings by mkdocstrings.

**Links into the repository** are written relative to the page's own file, as the repository has
them (`../../e2e/tests/engine/fencing.e2e.ts` from `docs/failure-model.md`). The hook turns a link to
a mounted file into a link to its page, a link to any other file that isn't Markdown (a test, a
model) into a link to that file served under `source/`, and a link to unmounted Markdown or an
architecture module (`.ael/*.k`) into its text and repository path. A link to nothing fails the build.

**What the site publishes.** Every linked path is resolved, symlinks included, before anything is
copied. Only files in the public source trees are served under `source/`: `bench/`, `cli/`,
`conformance/`, `docs/`, `e2e/`, `scripts/`, `sdk/`, `specs/` and `sql/` (`PUBLIC` in the hook).
The build fails, naming the page and the link, on a link

- that leads outside the repository, by `../` or through a symlink;
- into a private part of it, at any depth: `.empryo/`, `.worktrees/`, `.git/`, any other name that
  starts with a dot (except the module references above), `node_modules/`, `__pycache__/`;
- to any other non-Markdown file outside the public trees (`research/`, `epics/`, `adr/`, the
  top-level files). These trees stay out of the build.
- to a symlink, even one that stays in a public tree: link to the file itself;
- to an alias of a file: a name its directory doesn't list exactly (`NoDe_MoDuLeS/` on a filesystem
  that ignores case; private names are compared case-folded too), or a file with more than one hard
  link, since another of its names may be private.

What's published is the bytes that were checked, never the path read again: each published file and
each mounted page is opened once, a path component at a time and without following a symlink, its
name, type and link count are checked on that descriptor, and its bytes, read from it, are what
MkDocs writes. A file swapped for a symlink after the check changes nothing on the site.

That read isn't an atomic snapshot against a writer changing the file in place while the build
reads it. The hook compares the file's size, mtime and ctime before and after each read and reads
again when they changed, at most three times (`READ_TRIES`), then fails the build naming the file; a
change that keeps the size within the filesystem's timestamp granularity can't be seen. Don't build
while something rewrites the linked files. A linked or mounted file larger than 16 MiB
(`MAX_SOURCE_BYTES`) fails the build too, named, before it's read.

A link to Markdown outside the public trees (an ADR, an epic, a research report) still shows as its
text and path, and publishes nothing of the file.

## Samples

Every fenced code block a page renders as code is a sample, wherever it is: at the top level, in a
blockquote, a list item, an admonition, a tab or a details block. `samples.py` finds them with the
site's own Markdown (the extensions `mkdocs.yml` lists, SuperFences among them), so the tests see
exactly the blocks the site shows, with their text as the site renders it, and a fence the site
shows as text instead (an info string SuperFences rejects, a fence that never closes) fails them.
Every sample is either tested or illustrative, which its info string says, in braces (the form
attributes render from):

````md
```{.python title="workflow.py" data-test="workflow"}
```
```{.text data-test="effects-output" data-output="effects"}
```
```{.sh data-illustrative="needs-docker: the tests bring their own PostgreSQL"}
```
```sql {data-test="i1"}
```
````

The language may come first, outside the braces (`sql {data-test="i1"}`): SuperFences reads it
the same, and GitHub, which shows the mounted files in the repository, still highlights it. The
mounted files use that form.

- `data-test="<id>"`: a test in `e2e/tests/docs/` takes the sample from the page by its id
  (`docPage('<page>').sample('<id>')`) and runs it as the page has it: Python against a real
  database, shell commands in a terminal with only the test's database URL substituted. With
  `data-output="<id>"`, the sample is what sample `<id>` prints, and the test compares them.
- `data-illustrative="<reason>: <why>"`: not run. The reason is checked, so runnable code can't be
  marked illustrative: `needs-docker` (the commands use Docker or Podman), `placeholder` (the code
  holds a `<placeholder>` the reader replaces), `excerpt` (its lines are consecutive lines of a
  tested sample of the same page, byte for byte, blank lines and trailing spaces included: only the
  containers' indentation is removed from either), `fragment` (Python that doesn't compile on its
  own, or JSON that doesn't parse), `diagram` (a Mermaid diagram), `own-checks` (shell commands that
  are only the repository's own checks and suites, `OWN_CHECKS` in `support.ts`: `uv sync`,
  `uv run mypy`, `scripts/e2e.sh` and the like, which `scripts/lint.sh` and CI run; each line holds
  only plain words, quotes, `&&`, `||`, `;` and a comment, and the suite's own `RIPRESA_...=`
  settings before a command: any other shell syntax, a single `&` among it, fails the check),
  `other-library` (the code of a library a migration guide moves from, shown beside its Ripresa
  version: it imports Absurd's or DBOS's Python package, runs `absurdctl` or `dbos`, or calls
  Absurd's SQL functions, `OTHER_LIBRARIES` in `support.ts`, and never names Ripresa).

`tests/docs/samples.e2e.ts` fails on a sample that's neither, on an id no test runs, and on an
illustrative reason that doesn't hold, on the site's own pages and on every file it mounts.
