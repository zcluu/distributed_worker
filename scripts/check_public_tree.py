#!/usr/bin/env python3
"""Reject common secrets and machine-local state in a public source tree."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

IGNORED_DIRECTORIES = {
    ".distributedworker",
    ".git",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    "__pycache__",
    "build",
    "dist",
    "htmlcov",
    "node_modules",
}

PROHIBITED_NAMES = {
    ".env",
    ".env.local",
    "id_dsa",
    "id_ecdsa",
    "id_ed25519",
    "id_rsa",
}

PATTERNS = {
    "legacy product reference": re.compile(rf"\b{'Watch' + 'GPU'}\b", re.IGNORECASE),
    "private key": re.compile(r"BEGIN (?:DSA |EC |OPENSSH |PGP |RSA )?PRIVATE KEY"),
    "GitHub token": re.compile(r"(?:gh[opsu]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})"),
    "GitLab token": re.compile(r"glpat-[A-Za-z0-9_-]{20,}"),
    "AWS access key": re.compile(r"(?:AKIA|ASIA)[0-9A-Z]{16}"),
    "OpenAI API key": re.compile(r"sk-(?:proj-)?[A-Za-z0-9_-]{24,}"),
    "Hugging Face token": re.compile(r"hf_[A-Za-z0-9]{24,}"),
    "concrete Unix user path": re.compile(r"/(?:home|nfs\d*)/[A-Za-z0-9._-]+/"),
    "concrete macOS user path": re.compile(r"/Users/[A-Za-z0-9._-]+/"),
    "private IPv4 address": re.compile(
        r"(?<![0-9.])(?:10(?:\.\d{1,3}){3}|192\.168(?:\.\d{1,3}){2}|"
        r"172\.(?:1[6-9]|2\d|3[01])(?:\.\d{1,3}){2})(?![0-9.])"
    ),
    "concrete NVIDIA GPU UUID": re.compile(
        r"GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
        r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    ),
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=PROJECT_ROOT,
        help="source tree to inspect (default: project root)",
    )
    return parser


def inspect_tree(root: Path) -> list[str]:
    root = root.resolve()
    findings: list[str] = []
    if not root.is_dir():
        return [f"source root is not a directory: {root}"]

    for path in sorted(root.rglob("*")):
        try:
            relative = path.relative_to(root)
        except ValueError:
            continue
        if any(part in IGNORED_DIRECTORIES for part in relative.parts):
            continue
        if path.is_symlink():
            try:
                path.resolve(strict=True).relative_to(root)
            except (FileNotFoundError, RuntimeError, ValueError):
                findings.append(f"external or broken symbolic link: {relative}")
                continue
        if not path.is_file() or path.name == ".coverage":
            continue
        if path.name in PROHIBITED_NAMES or path.suffix.lower() in {".key", ".p12", ".pfx"}:
            findings.append(f"prohibited credential file: {relative}")
            continue
        try:
            data = path.read_bytes()
        except OSError as exc:
            findings.append(f"cannot read {relative}: {exc}")
            continue
        if b"\0" in data:
            continue
        text = data.decode("utf-8", errors="replace")
        for label, pattern in PATTERNS.items():
            for match in pattern.finditer(text):
                line = text.count("\n", 0, match.start()) + 1
                findings.append(f"{relative}:{line}: {label}")
    return findings


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    findings = inspect_tree(args.root)
    if findings:
        print("Public-tree check failed:", file=sys.stderr)
        for finding in findings:
            print(f"- {finding}", file=sys.stderr)
        return 1
    print("Public-tree check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
