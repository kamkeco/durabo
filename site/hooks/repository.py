"""MkDocs hook: shows files from elsewhere in the repository on the site, unchanged.

The specification, the contract, the CLI's and the versioning documents live where their owners keep
them (``docs/``). Each is mounted as a page at the site path ``MOUNTS`` gives it, read from its file
at every build, so the site never holds a copy that could drift.

Links are written as the repository has them, relative to the file they're in: in a mounted page,
and in the site's own pages (``site/docs``), whose links into the repository climb out of it
(``../../e2e/tests/...``). Each is resolved to a repository path and then rewritten:

- to a mounted page (or another page of the site): a link to that page;
- to any other file of the repository that isn't Markdown (a test, a TLA+ model, a script): a link to
  that file, served as is under ``source/``, so a guarantee's link opens the test that proves it;
- to Markdown that isn't on the site (an ADR, an epic): the link's text and its repository path,
  since that file's own links would lead further out of the site.

A link to a file that doesn't exist is left alone, and MkDocs' strict build fails on it.
"""

from __future__ import annotations

import os
import posixpath
import re
from pathlib import Path
from typing import Any

from mkdocs.config.defaults import MkDocsConfig
from mkdocs.structure.files import File, Files
from mkdocs.structure.pages import Page

SITE = Path(__file__).resolve().parent.parent
# RIPRESA_REPO: the repository, for a copy of the site built elsewhere (the docs tests do).
REPO = Path(os.environ.get("RIPRESA_REPO") or SITE.parent)
DOCS = "site/docs"

# Repository path -> site path.
MOUNTS: dict[str, str] = {
    "sdk/python/README.md": "reference/python-sdk.md",
    "docs/cli.md": "reference/cli.md",
    "docs/versioning.md": "versioning.md",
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

_linked: set[str] = set()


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


def _rewrite_link(match: re.Match[str], page: Page, pages: dict[str, str]) -> str:
    text, target = match.group("text"), match.group("target")
    if _EXTERNAL.match(target) or target.startswith(("#", "/")):
        return match.group(0)
    path, _, anchor = target.partition("#")
    if path == "":
        return match.group(0)
    here = _repo_path(page)
    resolved = posixpath.normpath(posixpath.join(posixpath.dirname(here), path))
    if resolved.startswith("../") or not (REPO / resolved).exists():
        return match.group(0)  # MkDocs reports it: no such file
    fragment = f"#{anchor}" if anchor else ""
    if resolved.endswith("/") or (REPO / resolved).is_dir():
        return f"{text} (`{resolved}/`)"
    site_here = posixpath.dirname(page.file.src_uri)
    if resolved in pages:
        return f"[{text}]({posixpath.relpath(pages[resolved], site_here or '.')}{fragment})"
    if resolved.endswith(".md"):
        return f"{text} (`{resolved}`)"
    _linked.add(resolved)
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
    for repo_path, site_path in MOUNTS.items():
        if files.get_file_from_path(site_path) is not None:
            raise ValueError(f"site/docs/{site_path} would hide {repo_path}: mounted files have no copy")
        files.append(File.generated(config, site_path, abs_src_path=str(REPO / repo_path)))
    return files


def on_page_markdown(markdown: str, page: Page, config: MkDocsConfig, files: Files, **_: Any) -> str:
    rewritten = _rewrite(markdown, page, _site_pages(files))
    for repo_path in sorted(_linked):
        uri = f"{SOURCE}/{repo_path}"
        if files.get_file_from_path(uri) is None:
            files.append(File.generated(config, uri, abs_src_path=str(REPO / repo_path)))
    return rewritten
