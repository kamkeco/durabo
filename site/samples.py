"""The samples of Markdown pages, found as the site renders them.

Reads JSON from stdin, ``[{"page": ..., "markdown": ...}, ...]``, and prints, for each page,
``{"page", "samples": [...], "problems": [...]}``. A sample is a fenced block that the site's own
Markdown (mkdocs.yml's ``markdown_extensions``, pymdownx.superfences among them) renders as code,
wherever it is: at the top level, in a blockquote, a list item, an admonition, a tab, a details
block. Each sample has

- ``line``: its opening fence's line in the page's file, from 1;
- ``info``: what follows the fence characters on that line;
- ``lang``: the language SuperFences renders it as;
- ``prefix``: the container's indentation and quote markers before its fence;
- ``code``: its text exactly as the site renders it (and a reader copies it): each line with only
  the container's prefix removed, nothing else trimmed.

A fence the site doesn't render as code (an info string SuperFences rejects, a fence that never
closes) is a problem: it shows on the page as text.

The scan is SuperFences' own: this wraps the methods of its preprocessor that find a fence's
opening and finish a block, and reads the line each was at from SuperFences' loop.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import markdown
from mkdocs.config import load_config
from mkdocs.utils.meta import get_data
from pymdownx import superfences

SITE = Path(__file__).resolve().parent
Pre = superfences.SuperFencesBlockPreprocessor

_openings: list[dict[str, Any]] = []
_blocks: list[dict[str, Any]] = []


def _line_in_loop() -> int:
    """The index of the line SuperFences' loop (search_nested) is at."""
    frame = sys._getframe(1)
    while frame is not None and frame.f_code.co_name != "search_nested":
        frame = frame.f_back
    if frame is None or "count" not in frame.f_locals:
        raise RuntimeError("pymdownx.superfences changed: samples.py can't find its scan loop")
    return frame.f_locals["count"]


def _wrap_opening(name: str) -> None:
    original = getattr(Pre, name)

    def opening(self: Pre, m: Any) -> bool:
        okay = original(self, m)
        _openings.append({"index": _line_in_loop(), "okay": bool(okay), "text": m.string})
        return okay

    setattr(Pre, name, opening)


for _name in ("parse_options", "handle_attrs", "handle_unrecognized"):
    _wrap_opening(_name)

_process = Pre.process_nested_block


def _process_block(self: Pre, ws: str, content: str, start: int, end: int) -> None:
    before = len(self.stack)
    record = {
        "start": start,
        "end": end,
        "lang": self.lang or "",
        "lines": list(self.code),
        "cut": self.ws_virtual_len,
        "prefix": self.ws,
    }
    _process(self, ws, content, start, end)
    if len(self.stack) > before:  # SuperFences stored it: the page shows it as code
        _blocks.append(record)


Pre.process_nested_block = _process_block


def _markdown() -> markdown.Markdown:
    config = load_config(str(SITE / "mkdocs.yml"))
    return markdown.Markdown(extensions=config["markdown_extensions"], extension_configs=config["mdx_configs"])


def scan(md: markdown.Markdown, page: str, text: str) -> dict[str, Any]:
    body, _ = get_data(text)
    if not text.endswith(body):
        raise RuntimeError(f"{page}: can't place the page's body after its front matter")
    offset = text[: len(text) - len(body)].count("\n")
    _openings.clear()
    _blocks.clear()
    md.reset()
    md.convert(body)
    source = body.split("\n")
    # The opening at each line SuperFences tried (the outermost handler's verdict is the last).
    tried = {o["index"]: o for o in _openings}
    for index, o in tried.items():
        if source[index].expandtabs(md.tab_length).rstrip() != o["text"].rstrip():
            raise RuntimeError(f"{page}:{offset + index + 1}: SuperFences' lines don't match the file's")
    samples = []
    for block in _blocks:
        start = block["start"]
        opening = source[start]
        fence_at = len(opening) - len(opening.lstrip("> \t"))
        fence = opening[fence_at:]
        marks = len(fence) - len(fence.lstrip(fence[0]))
        # Each content line as the file has it, less only the container's prefix (as SuperFences
        # cuts it; a whitespace-only line is empty after Markdown's own normalization).
        code = [line[block["cut"] :] for line in block["lines"]]
        samples.append(
            {
                "line": offset + start + 1,
                "info": fence[marks:].strip(),
                "lang": block["lang"],
                "prefix": block["prefix"],
                "code": "\n".join(code) + ("\n" if code else ""),
            }
        )
    rendered = {b["start"] for b in _blocks}
    problems = [
        f"{page}:{offset + o['index'] + 1}: the site renders this fence as text, not code"
        + (" (SuperFences rejects its info string)" if not o["okay"] else " (it never closes)")
        for o in tried.values()
        if o["index"] not in rendered
    ]
    return {"page": page, "samples": samples, "problems": problems}


def main() -> None:
    pages = json.load(sys.stdin)
    md = _markdown()
    json.dump([scan(md, p["page"], p["markdown"]) for p in pages], sys.stdout)


if __name__ == "__main__":
    main()
