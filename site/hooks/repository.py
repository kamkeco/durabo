"""MkDocs hook: shows files from elsewhere in the repository on the site, unchanged.

The specification, the contract, the CLI's and the versioning documents live where their owners keep
them (``docs/``). Each is mounted as a page at the site path ``MOUNTS`` gives it, read from its file
at every build, so the site never holds a copy that could drift.

Links are written as the repository has them, relative to the file they're in: in a mounted page,
and in the site's own pages (``site/docs``), whose links into the repository climb out of it
(``../../e2e/tests/...``). Each is resolved to a repository path and then rewritten:

- to a mounted page (or another page of the site): a link to that page;
- to any other file of the repository that isn't Markdown (a test, a TLA+ model, a script) in one of
  the public source trees (``PUBLIC``): a link to that file, served as is under ``source/``, so a
  guarantee's link opens the test that proves it;
- to Markdown that isn't on the site (an ADR, an epic) or an architecture module (``.ael/*.k``):
  the link's text and its repository path. Nothing of the file is published.

Every linked path is resolved first, symlinks included. A link that leads outside the repository,
through a private part of it (``.empryo/``, ``.worktrees/``, ``.git/``, any other directory or file
whose name starts with a dot except the module references above, ``PRIVATE_NAMES``), or to a file
that would be published from outside ``PUBLIC`` (``research/``, say) fails the build with a warning
that names it. To rule out aliases, private names are compared case-folded
(macOS's filesystem ignores case, so ``NoDe_MoDuLeS`` opens ``node_modules``), a file is published
only under the exact name each of its directories lists for it, and never when it has more than one
hard link (another name for it may be private).

The site publishes the bytes it checked, never a path read again later: each published file (and
each mounted page) is opened once, one path component at a time from the repository's root, without
following a symlink anywhere; its name, its type and its link count are checked on that descriptor,
and its bytes, read from it, are what MkDocs is given (``File.generated(content=...)``). A file
replaced by a symlink after the check is never reopened, so it can't swap in a private one.

The read isn't an atomic snapshot: a writer changing the file in place while it's read could mix
two versions. So the file's size, mtime and ctime are compared before and after each read, and a
read they say the file changed during is done again, at most ``READ_TRIES`` times, then the file is
refused, named. (A change that keeps the size and falls within the filesystem's timestamp granularity
can't be seen this way.) A file larger than ``MAX_SOURCE_BYTES`` is refused, named, before it's read.

A link to a file that doesn't exist is left alone, and MkDocs' strict build fails on it.
"""

from __future__ import annotations

import logging
import os
import posixpath
import re
import stat
from pathlib import Path
from typing import Any

from mkdocs.config.defaults import MkDocsConfig
from mkdocs.structure.files import File, Files
from mkdocs.structure.pages import Page

SITE = Path(__file__).resolve().parent.parent
# RIPRESA_REPO: the repository, for a copy of the site built elsewhere (the docs tests do).
REPO = Path(os.environ.get("RIPRESA_REPO") or SITE.parent).resolve()
DOCS = "site/docs"

# The trees whose files the site may publish under source/: the code, the tests, the models and the
# documents users are pointed to. research/, epics/, adr/ and the repository's top-level files aren't
# among them (a link to their Markdown shows its path, and publishes nothing).
PUBLIC = ("bench", "cli", "conformance", "docs", "e2e", "scripts", "sdk", "specs", "sql")
# Never linked at all, wherever they are: they hold private notes, other checkouts, git's own files.
PRIVATE_NAMES = ("node_modules", "__pycache__")
# The largest file the site publishes or mounts, and how many reads a file may change during.
MAX_SOURCE_BYTES = 16 << 20
READ_TRIES = 3

log = logging.getLogger("mkdocs.hooks.repository")

# Repository path -> site path.
MOUNTS: dict[str, str] = {
    "sdk/python/README.md": "reference/python-sdk.md",
    "docs/cli.md": "reference/cli.md",
    "docs/versioning.md": "versioning.md",
    "docs/upgrading.md": "operations/upgrades.md",
    "docs/stable/sql.md": "reference/stable/sql.md",
    "docs/stable/python.md": "reference/stable/python.md",
    "docs/stable/cli.md": "reference/stable/cli.md",
    "docs/stable/observability.md": "reference/stable/observability.md",
    "docs/design/core-contract.md": "reference/core-contract.md",
    "docs/spec/sql-protocol.md": "reference/spec/sql-protocol.md",
    "docs/spec/state-machine.md": "reference/spec/state-machine.md",
    "docs/spec/failure-model.md": "reference/spec/failure-model.md",
    "docs/spec/invariants.md": "reference/spec/invariants.md",
    "docs/spec/traceability.md": "reference/spec/traceability.md",
    "docs/spec/open-issues.md": "reference/spec/open-issues.md",
}
SOURCE = "source"

_FENCE = re.compile(r"^ *(```|~~~)")
_CODE_SPAN = re.compile(r"(`+)(?:(?!\1).)+?\1")
_LINK = re.compile(r"(?<!!)\[(?P<text>(?:[^\[\]]|\[[^\]]*\])*)\]\((?P<target>[^()\s]+)\)")
_EXTERNAL = re.compile(r"^[a-z][a-z0-9+.-]*:", re.IGNORECASE)

# Repository path -> the bytes checked and published for it.
_linked: dict[str, bytes] = {}


def _repo_path(page: Page) -> str:
    """The page's file as a repository path."""
    src = page.file.src_uri
    for repo_path, site_path in MOUNTS.items():
        if site_path == src:
            return repo_path
    return f"{DOCS}/{src}"


def _site_pages(files: Files) -> dict[str, str]:
    """Repository path -> site path, for every page of the site."""
    pages = {f"{DOCS}/{f.src_uri}": f.src_uri for f in files.documentation_pages()}
    pages.update(MOUNTS)
    return pages


def _private(parts: tuple[str, ...]) -> bool:
    return any(part.startswith(".") or part.casefold() in PRIVATE_NAMES for part in parts)


def _snapshot(inside: str) -> bytes | str:
    """This repository file's bytes, or why the site may not publish them.

    The file is opened once, a component at a time from the repository's root, and no symlink is
    followed (``O_NOFOLLOW`` on every component): what's checked and read is one descriptor, so a
    path changed after the check changes nothing. A filesystem that ignores case (or Unicode
    normalization) opens a file under names its directories don't list; only the listed name,
    compared exactly, is the file's, and the listed entry must be the opened one (same inode).
    """
    parts = inside.split("/")
    fds: list[int] = []
    try:
        try:
            fds.append(os.open(REPO, os.O_RDONLY | os.O_DIRECTORY))
        except OSError as e:
            return f"the repository can't be opened ({e.strerror})"
        for i, part in enumerate(parts):
            here, last = fds[-1], i == len(parts) - 1
            done = "/".join(parts[: i + 1])
            flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_NONBLOCK if last else os.O_DIRECTORY)
            try:
                fd = os.open(part, flags, dir_fd=here)
            except OSError as e:
                return f"{done} can't be opened without following a symlink ({e.strerror}); link to the file itself"
            fds.append(fd)
            try:
                names = os.listdir(here)
                entry = os.stat(part, dir_fd=here, follow_symlinks=False)
            except OSError as e:
                return f"{done} can't be listed ({e.strerror})"
            opened = os.fstat(fd)
            if part not in names or (entry.st_dev, entry.st_ino) != (opened.st_dev, opened.st_ino):
                listed = [n for n in names if n.casefold() == part.casefold()]
                real = "/".join([*parts[:i], listed[0]]) if listed else "a name its directory doesn't list"
                return f"{inside} isn't the file's own name (the filesystem has it as {real}); link to it as it's named"
        opened = os.fstat(fds[-1])
        if not stat.S_ISREG(opened.st_mode):
            return f"{inside} isn't a regular file"
        if opened.st_nlink > 1:
            return f"{inside} has {opened.st_nlink} hard links, and another name for it may be private"
        return _read_steady(fds[-1], inside)
    finally:
        for fd in fds:
            os.close(fd)


def _unchanged(before: os.stat_result, after: os.stat_result) -> bool:
    def key(s: os.stat_result) -> tuple[int, int, int]:
        return (s.st_size, s.st_mtime_ns, s.st_ctime_ns)

    return key(before) == key(after)


def _read_steady(fd: int, inside: str) -> bytes | str:
    """The regular file's bytes, read from its descriptor while its metadata stayed the same, or why not.

    Not an atomic snapshot (see the module's docstring): a read during which the size, mtime or ctime
    changed is done again, and after ``READ_TRIES`` such reads the file is refused.
    """
    limit = f"more than the site publishes ({MAX_SOURCE_BYTES} bytes, {MAX_SOURCE_BYTES >> 20} MiB)"
    data = bytearray()
    for _ in range(READ_TRIES):
        before = os.fstat(fd)
        if before.st_size > MAX_SOURCE_BYTES:
            return f"{inside} is {before.st_size} bytes, {limit}"
        os.lseek(fd, 0, os.SEEK_SET)
        data = bytearray()
        while len(data) <= MAX_SOURCE_BYTES and (chunk := os.read(fd, 1 << 20)):
            data += chunk
        after = os.fstat(fd)
        if _unchanged(before, after) and len(data) == after.st_size:
            return bytes(data)
    if len(data) > MAX_SOURCE_BYTES:
        return f"{inside} grew past {MAX_SOURCE_BYTES} bytes while it was read, {limit}"
    return f"{inside} changed while it was read, {READ_TRIES} times (its size, mtime or ctime); publish it once nothing writes it"


def _refusal(resolved: str, canonical: Path) -> str | None:
    """Why the site may not link to this repository path (resolved lexically), or None."""
    try:
        inside = canonical.relative_to(REPO)
    except ValueError:
        return f"it leads outside the repository (to {canonical})"
    lexical = Path(resolved).parts
    if _private(lexical) or _private(inside.parts):
        return f"it leads into a private part of the repository ({inside.as_posix()})"
    return None


def _refuse(page: Page, target: str, text: str, why: str) -> str:
    log.warning(f"Doc file '{page.file.src_uri}' links to '{target}', which the site doesn't publish: {why}")
    return text


def _rewrite_link(match: re.Match[str], page: Page, pages: dict[str, str]) -> str:
    text, target = match.group("text"), match.group("target")
    if _EXTERNAL.match(target) or target.startswith(("#", "/")):
        return match.group(0)
    path, _, anchor = target.partition("#")
    if path == "":
        return match.group(0)
    here = _repo_path(page)
    resolved = posixpath.normpath(posixpath.join(posixpath.dirname(here), path))
    canonical = (REPO / resolved).resolve()
    if resolved.startswith("../") or resolved == "..":
        return _refuse(page, target, text, f"it leads outside the repository (to {canonical})")
    # Keep links to the architecture clickable in the repository. On the site show only the
    # path, like an unmounted ADR. Never add a dot directory to PUBLIC or follow an alias.
    if re.fullmatch(r"\.ael/[a-z][a-z_]*\.k", resolved):
        if canonical != REPO / resolved or not canonical.is_file():
            return _refuse(page, target, text, "link directly to an existing architecture module")
        return f"{text} (`{resolved}`)"
    why = _refusal(resolved, canonical)
    if why is not None:
        return _refuse(page, target, text, why)
    if not canonical.exists():
        return match.group(0)  # a dangling symlink: MkDocs reports it
    fragment = f"#{anchor}" if anchor else ""
    if resolved.endswith("/") or canonical.is_dir():
        return f"{text} (`{resolved}/`)"
    site_here = posixpath.dirname(page.file.src_uri)
    if resolved in pages:
        return f"[{text}]({posixpath.relpath(pages[resolved], site_here or '.')}{fragment})"
    if resolved.endswith(".md"):
        return f"{text} (`{resolved}`)"
    inside = canonical.relative_to(REPO).as_posix()
    if resolved.split("/")[0] not in PUBLIC or inside.split("/")[0] not in PUBLIC:
        return _refuse(page, target, text, f"{inside} is outside the public source trees ({', '.join(PUBLIC)})")
    if inside != resolved:
        return _refuse(page, target, text, f"it is a symlink (to {inside}); link to the file itself")
    if resolved not in _linked:
        snapshot = _snapshot(inside)
        if isinstance(snapshot, str):
            return _refuse(page, target, text, snapshot)
        _linked[resolved] = snapshot
    return f"[{text}]({posixpath.relpath(f'{SOURCE}/{resolved}', site_here or '.')}{fragment})"


def _rewrite(markdown: str, page: Page, pages: dict[str, str]) -> str:
    out: list[str] = []
    fence: str | None = None
    for line in markdown.split("\n"):
        opening = _FENCE.match(line)
        if fence is not None:
            if opening is not None and opening.group(1) == fence:
                fence = None
            out.append(line)
            continue
        if opening is not None:
            fence = opening.group(1)
            out.append(line)
            continue
        # A link that starts inside a code span is code: keep it. (A code span inside a link's text
        # is just its text.)
        spans = [(s.start(), s.end()) for s in _CODE_SPAN.finditer(line)]

        def replace(m: re.Match[str], spans: list[tuple[int, int]] = spans) -> str:
            if any(start <= m.start() < end for start, end in spans):
                return m.group(0)
            return _rewrite_link(m, page, pages)

        out.append(_LINK.sub(replace, line))
    return "\n".join(out)


def on_files(files: Files, config: MkDocsConfig, **_: Any) -> Files:
    _linked.clear()  # every build reads its files afresh (mkdocs serve rebuilds in one process)
    for repo_path, site_path in MOUNTS.items():
        if files.get_file_from_path(site_path) is not None:
            raise ValueError(f"site/docs/{site_path} would hide {repo_path}: mounted files have no copy")
        content = _snapshot(repo_path)
        if isinstance(content, str):
            raise ValueError(f"{repo_path} can't be mounted: {content}")  # noqa: TRY004 (a refusal: _snapshot's str says why, not a wrong type)
        files.append(File.generated(config, site_path, content=content))
    return files


def on_page_markdown(markdown: str, page: Page, config: MkDocsConfig, files: Files, **_: Any) -> str:
    rewritten = _rewrite(markdown, page, _site_pages(files))
    for repo_path, content in sorted(_linked.items()):
        uri = f"{SOURCE}/{repo_path}"
        if files.get_file_from_path(uri) is None:
            files.append(File.generated(config, uri, content=content))
    return rewritten
