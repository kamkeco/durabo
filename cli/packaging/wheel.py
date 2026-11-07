#!/usr/bin/env python3
"""Wrap the CLI's single executable in a wheel for this platform, as ruff and uv ship theirs.

    python3 cli/packaging/wheel.py --exe cli/dist/ripresa --out <dir> [--tag <platform tag>]

The executable goes in the wheel's .data/scripts, so pip and uv install it as the environment's
`ripresa` script, byte for byte; the `ripresa_cli` module finds it (`python -m ripresa_cli ...`
runs it, for an environment whose scripts aren't on PATH). The distribution is `ripresa-cli`, a
placeholder until the project lead names it: the Python SDK is `ripresa`, with the import package
`ripresa` and no scripts, so the two install side by side and `python -m ripresa migrate` stays the
SDK's. Standard library only. Timestamps come from SOURCE_DATE_EPOCH and the entries are written in
a fixed order with fixed modes, so two builds from one executable are identical.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import sys
import time
import zipfile
from pathlib import Path

DISTRIBUTION = "ripresa-cli"
PACKAGE = "ripresa_cli"
CLI_DIR = Path(__file__).resolve().parent.parent

# Each platform the single executable is built for, with the floor of the Node binary it is: Node
# 24's Linux builds need glibc 2.28 (no musl), its macOS builds macOS 13.5. Wheel tags name macOS
# 11 and later by major version only (pip offers macosx_13_0 on every 13.x), so 13.0 it is.
TAGS = {
    ("Linux", "x86_64"): "manylinux_2_28_x86_64",
    ("Linux", "aarch64"): "manylinux_2_28_aarch64",
    ("Darwin", "arm64"): "macosx_13_0_arm64",
    ("Darwin", "x86_64"): "macosx_13_0_x86_64",
}

INIT = '''"""The Ripresa command line, installed as the `ripresa` script by the ripresa-cli wheel."""

from __future__ import annotations

import os
import sys
import sysconfig


def find_ripresa_bin() -> str:
    """The path of the `ripresa` executable this wheel installed."""
    dirs = [sysconfig.get_path("scripts")]
    if sys.version_info >= (3, 10):
        dirs.append(sysconfig.get_path("scripts", sysconfig.get_preferred_scheme("user")))
    # pip install --target puts the scripts in <target>/bin, beside this package.
    dirs.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin"))
    for directory in dirs:
        path = os.path.join(directory, "ripresa")
        if os.path.isfile(path) and os.access(path, os.X_OK):
            return path
    raise FileNotFoundError("the ripresa executable isn't installed in any of " + ", ".join(dirs))
'''

MAIN = '''"""python -m ripresa_cli: runs the `ripresa` executable with these arguments."""

from __future__ import annotations

import os
import sys

from ripresa_cli import find_ripresa_bin


def main() -> None:
    path = find_ripresa_bin()
    os.execv(path, [path, *sys.argv[1:]])


if __name__ == "__main__":
    main()
'''


def record_hash(data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"sha256={digest}"


def build(exe: Path, out: Path, tag: str) -> Path:
    version = json.loads((CLI_DIR / "package.json").read_text())["version"]
    readme = (CLI_DIR / "README.md").read_text()
    dist_info = f"{PACKAGE}-{version}.dist-info"
    metadata = "\n".join(
        [
            "Metadata-Version: 2.4",
            f"Name: {DISTRIBUTION}",
            f"Version: {version}",
            "Summary: The Ripresa command line: install, diagnose, inspect and administer Ripresa on PostgreSQL",
            "License-Expression: Apache-2.0",
            "License-File: LICENSE",
            "License-File: NOTICE",
            "Requires-Python: >=3.9",
            "Classifier: Environment :: Console",
            "Classifier: Topic :: Database",
            "Description-Content-Type: text/markdown",
            "",
            readme,
        ]
    )
    wheel = "\n".join(
        [
            "Wheel-Version: 1.0",
            "Generator: ripresa cli/packaging/wheel.py",
            "Root-Is-Purelib: false",
            f"Tag: py3-none-{tag}",
            "",
        ]
    )
    # (name, bytes, executable), in the order they're written; RECORD comes last.
    entries: list[tuple[str, bytes, bool]] = [
        (f"{PACKAGE}/__init__.py", INIT.encode(), False),
        (f"{PACKAGE}/__main__.py", MAIN.encode(), False),
        (f"{PACKAGE}-{version}.data/scripts/ripresa", exe.read_bytes(), True),
        (f"{dist_info}/METADATA", metadata.encode(), False),
        (f"{dist_info}/WHEEL", wheel.encode(), False),
        (f"{dist_info}/licenses/LICENSE", (CLI_DIR / "LICENSE").read_bytes(), False),
        (f"{dist_info}/licenses/NOTICE", (CLI_DIR / "NOTICE").read_bytes(), False),
    ]
    record = "".join(f"{name},{record_hash(data)},{len(data)}\n" for name, data, _ in entries)
    entries.append((f"{dist_info}/RECORD", (record + f"{dist_info}/RECORD,,\n").encode(), False))

    epoch = int(os.environ.get("SOURCE_DATE_EPOCH", "315532800"))
    stamp = time.gmtime(max(epoch, 315532800))[:6]  # zip can't say anything before 1980
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{PACKAGE}-{version}-py3-none-{tag}.whl"
    partial = path.with_suffix(f".{os.getpid()}.tmp")
    with zipfile.ZipFile(partial, "w") as archive:
        for name, data, executable in entries:
            info = zipfile.ZipInfo(name, date_time=stamp)  # type: ignore[arg-type]
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3  # Unix, so installers read the mode below
            info.external_attr = ((0o100755 if executable else 0o100644) & 0xFFFF) << 16
            archive.writestr(info, data, compresslevel=6)
    partial.replace(path)
    return path


def main() -> int:
    parser = argparse.ArgumentParser(description="Wrap the CLI's single executable in a wheel.")
    parser.add_argument("--exe", type=Path, required=True, help="the single executable (scripts/build-cli.sh)")
    parser.add_argument("--out", type=Path, required=True, help="the directory to write the wheel to")
    parser.add_argument("--tag", help="the platform tag; by default this machine's (" + ", ".join(TAGS.values()) + ")")
    args = parser.parse_args()
    tag = args.tag or TAGS.get((platform.system(), platform.machine()))
    if tag is None:
        print(f"wheel.py: no wheel for {platform.system()} {platform.machine()}: pass --tag", file=sys.stderr)
        return 2
    if not args.exe.is_file() or not os.access(args.exe, os.X_OK):
        print(f"wheel.py: {args.exe} isn't an executable file: run scripts/build-cli.sh", file=sys.stderr)
        return 2
    print(build(args.exe, args.out, tag))
    return 0


if __name__ == "__main__":
    sys.exit(main())
