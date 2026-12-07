"""tools/check_text.py rejects invisible and reordering characters and nothing else.

Usage: smoke_check_text.py <path to check_text.py>."""
import pathlib
import subprocess
import sys
import tempfile


def run(script, *args, cwd=None):
    return subprocess.run([sys.executable, "-I", script, *args], capture_output=True, text=True,
                          timeout=60, cwd=cwd)


def main():
    script = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-check-text-") as directory:
        root = pathlib.Path(directory)

        def write(name, content, binary=False):
            path = root / name
            path.write_bytes(content if binary else content.encode("utf-8"))
            return str(path)

        # Text that must pass: other languages, symbols, tabs, CRLF, a leading byte order mark.
        clean = [
            write("plain.cpp", "int main() { return 0; }\n"),
            write("tabs.txt", "a\tb\r\nc\n"),
            write("russian.cpp", "// Удаляем самый старый элемент №1\nint x;\n"),
            write("symbols.md", "arrows → and ≥ and “quotes” and — dashes, é, 日本語, 🙂\n"),
            write("bom.txt", "\ufeffstarts with a byte order mark\n"),
            write("binary.bin", b"\x00\x01\xff\xfe\x00 \xe2\x80\xae", binary=True),
            write("latin1.txt", b"caf\xe9 not valid utf-8\n", binary=True),
        ]
        result = run(script, *clean)
        assert result.returncode == 0 and "clean" in result.stdout, result

        # Each of these must be reported, with its position and code point.
        planted = {
            "bidi override": ("\u202e", "U+202E"),
            "bidi isolate": ("\u2066", "U+2066"),
            "zero width space": ("\u200b", "U+200B"),
            "zero width joiner": ("\u200d", "U+200D"),
            "word joiner": ("\u2060", "U+2060"),
            "byte order mark inside": ("\ufeff", "U+FEFF"),
            "no-break space": ("\u00a0", "U+00A0"),
            "line separator": ("\u2028", "U+2028"),
            "private use": ("\ue000", "U+E000"),
            "variation selector": ("\ufe0f", "U+FE0F"),
            "hangul filler": ("\u3164", "U+3164"),
            "control character": ("\x07", "U+0007"),
            "escape": ("\x1b", "U+001B"),
        }
        for name, (ch, code) in planted.items():
            path = write("planted.cpp", f"int a;\nint b; // before{ch}after\n")
            result = run(script, path)
            assert result.returncode == 1, (name, result)
            assert f"planted.cpp:2:" in result.stdout and code in result.stdout, (name, result)
        # A BOM is only fine as the very first character.
        result = run(script, write("late-bom.txt", "x\ufeff\n"))
        assert result.returncode == 1 and "U+FEFF" in result.stdout, result
        # Several files: all findings are reported, the exit code is still 1.
        a = write("a.txt", "one\u200btwo\n")
        b = write("b.txt", "fine\n")
        c = write("c.txt", "three\u202efour\n")
        result = run(script, a, b, c)
        assert result.returncode == 1 and "a.txt:1:" in result.stdout and "c.txt:1:" in result.stdout \
            and "b.txt" not in result.stdout, result

        # Usage errors and a missing file.
        assert run(script, "--bogus").returncode == 2
        assert run(script, "--root").returncode == 2
        assert run(script, str(root / "missing.txt")).returncode == 1

        # Without arguments the files tracked by git are checked, and only those.
        repo = root / "repo"
        repo.mkdir()
        git = lambda *args: subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
        if git("init", "-q").returncode == 0:
            (repo / "good.txt").write_text("fine\n", encoding="utf-8")
            (repo / "untracked.txt").write_text("bad\u202e\n", encoding="utf-8")
            git("add", "good.txt")
            result = run(script, "--root", str(repo))
            assert result.returncode == 0 and "1 file(s) clean" in result.stdout, result
            (repo / "bad.txt").write_text("bad\u200b\n", encoding="utf-8")
            git("add", "bad.txt")
            result = run(script, "--root", str(repo))
            assert result.returncode == 1 and "bad.txt:1:4" in result.stdout, result
            assert "untracked.txt" not in result.stdout, result
        # Not a repository: exit 3, so CTest can skip it.
        result = run(script, "--root", str(root / "no-such-directory"))
        assert result.returncode == 3, result
    print("check text: ok")


if __name__ == "__main__":
    main()
