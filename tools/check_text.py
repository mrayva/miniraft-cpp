#!/usr/bin/env python3
"""Reject characters in text files that a reader cannot see or that reorder what they see.

Bidirectional controls (U+202A..U+202E, U+2066..U+2069), zero-width and joining
characters, a byte order mark inside a file, other format and control characters,
private use code points, line and paragraph separators, spaces other than U+0020
(a no-break space looks like a space), variation selectors and a few characters that
render as blank. Tab, newline and carriage return are allowed. Any other language,
punctuation or symbol is left alone: this checks visibility, not style.

Usage: check_text.py [--root DIR] [FILE...]
Without FILE, every file tracked by git under DIR (default: the current directory) is
checked, except the contents of submodules. A file with a NUL byte or that is not valid
UTF-8 is binary and skipped. Exit 0: clean; 1: findings; 2: usage; 3: no file list (git).
"""

import os
import subprocess
import sys
import unicodedata

ALLOWED = {"\t", "\n", "\r"}

# Blank when rendered, yet not in the categories rejected below.
BLANK_LOOKALIKES = {0x034F, 0x115F, 0x1160, 0x17B4, 0x17B5, 0x180E, 0x3164, 0xFFA0}


def reason(ch, at_file_start):
    """Why `ch` is rejected, or None."""
    if ch in ALLOWED:
        return None
    code = ord(ch)
    if code == 0xFEFF and at_file_start:
        return None  # A byte order mark written by an editor.
    if code in BLANK_LOOKALIKES:
        return "blank-looking character"
    if 0xFE00 <= code <= 0xFE0F or 0xE0100 <= code <= 0xE01EF:
        return "variation selector"
    category = unicodedata.category(ch)
    if category == "Zs" and ch != " ":
        return "space other than U+0020"
    if category in ("Cc", "Cf", "Co", "Zl", "Zp"):
        return "invisible or control character"
    return None


def check_text(name, text):
    findings = []
    seen = set()
    for line_no, line in enumerate(text.split("\n"), 1):
        for column, ch in enumerate(line, 1):
            why = reason(ch, line_no == 1 and column == 1)
            if why and ch not in seen:
                seen.add(ch)
                findings.append(f"{name}:{line_no}:{column}: {why} U+{ord(ch):04X} "
                                f"{unicodedata.name(ch, 'unnamed')}")
    return findings


def check_file(path):
    try:
        with open(path, "rb") as handle:
            data = handle.read()
    except OSError as error:
        return [f"{path}: cannot read: {error.strerror}"]
    if b"\0" in data:
        return []
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return []
    return check_text(path, text)


def tracked_files(root):
    try:
        result = subprocess.run(["git", "-C", root, "ls-files", "-z", "--cached"],
                                check=True, capture_output=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    names = [name for name in result.stdout.decode("utf-8", "surrogateescape").split("\0") if name]
    return [os.path.join(root, name) for name in names
            if os.path.isfile(os.path.join(root, name)) and not os.path.islink(os.path.join(root, name))]


def main(argv):
    root = "."
    files = []
    args = list(argv)
    while args:
        arg = args.pop(0)
        if arg == "--root":
            if not args:
                print("usage: check_text.py [--root DIR] [FILE...]", file=sys.stderr)
                return 2
            root = args.pop(0)
        elif arg.startswith("-"):
            print("usage: check_text.py [--root DIR] [FILE...]", file=sys.stderr)
            return 2
        else:
            files.append(arg)
    if not files:
        files = tracked_files(root)
        if files is None:
            print("check_text.py: cannot list files with git", file=sys.stderr)
            return 3
    findings = []
    for path in files:
        findings.extend(check_file(path))
    for line in findings:
        print(line)
    if findings:
        print(f"check_text.py: {len(findings)} finding(s)", file=sys.stderr)
        return 1
    print(f"check_text.py: {len(files)} file(s) clean")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
