#!/usr/bin/env python3
"""Check AIRC test commands for demonstrated BusyBox incompatibilities."""

from __future__ import annotations

import argparse
from bisect import bisect_right
from contextlib import ExitStack
from dataclasses import dataclass
import errno
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys

LEXEME = re.compile(
    r"(?P<comment>//[^\n]*)|(?P<block_comment>/\*)"
    r'|(?P<raw>b?r(?P<fence>\#*)"(?P<body>.*?)"(?P=fence))'
    r'|(?P<string>b?"(?:\\.|[^"\\])*")'
    r"|(?P<char>b?'(?:\\(?:u\{[^}]*\}|.)|[^'\\\n])')"
    r"|(?P<word>[A-Za-z_][A-Za-z0-9_]*|::|[^\s])",
    re.DOTALL,
)
COMMENT_DELIMITER = re.compile(r"/\*|\*/")
ESCAPE = re.compile(r'\\(?:x([0-9a-fA-F]{2})|([nrt"\\]))')
ESCAPES = {"n": "\n", "r": "\r", "t": "\t", '"': '"', "\\": "\\"}
RULES = {
    ("kill", "--"): "pass the signal and PID without the separator",
    ("date", "%N"): "use an explicit nanosecond clock such as Python time.time_ns()",
    ("find", "-printf"): "use portable find output and format it separately",
    ("grep", "-P"): "use grep -E or a portable pattern",
    ("sort", "--parallel"): "omit the parallelism option",
    ("mktemp", "--suffix"): "use a portable template ending in Xs",
}
VALUE_OPTIONS = {
    "date": {"-d", "-f", "-r", "-s", "--date", "--file", "--reference", "--set"},
    "find": {"-name", "-path"},
    "grep": {
        "-e", "-f", "-A", "-B", "-C", "-D", "-d", "-m",
        "--regexp", "--file", "--after-context", "--before-context", "--context",
        "--devices", "--directories", "--max-count", "--include", "--exclude",
        "--exclude-dir", "--exclude-from", "--label",
    },
    "sort": {
        "-o", "-T", "-k", "-S", "-t",
        "--output", "--temporary-directory", "--key", "--buffer-size",
        "--field-separator",
    },
    "mktemp": {"-p"},
}
LONG_RULES = {"--parallel", "--suffix"}
SHORT_OPTIONS = re.compile(r"-[A-Za-z]+")
DATE_DIRECTIVE = re.compile(r"%%|%[-_0^#]*[0-9]*N")
STRING_NEWLINE = re.compile(ESCAPE.pattern + r"|\n")
OPENERS = {"[": "]", "(": ")", "{": "}"}
SHELLS = {"sh", "bash", "dash", "ash"}
SHEBANG = re.compile(r"#![^\n]*(?:/| )(?:ba|da|a)?sh\b")
SHELL_TOKEN = re.compile(
    r"""(?P<space>\s+)|(?P<redirect>[0-9]*(?:>>?|<<?)[&]?)"""
    r"""|(?P<separator>[;&|()]+)"""
    r"""|(?P<word>(?:'[^']*'|"(?:\\.|[^"\\])*"|\\.|[^\s'"\\;&|()<>])+)"""
)
SHELL_PREFIXES = {"if", "elif", "then", "else", "do", "!", "exec", "command", "env"}
ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*=")


@dataclass(frozen=True)
class Token:
    value: str
    offset: int
    literal: bool = False
    encoded: str | None = None


def decode_escape(match):
    if match[1]:
        return chr(int(match[1], 16))
    return ESCAPES[match[2]]


def lex(source):
    offset = 0
    while True:
        match = LEXEME.search(source, offset)
        if match is None:
            break
        offset = match.end()
        if match.group("block_comment"):
            depth = 1
            for delimiter in COMMENT_DELIMITER.finditer(source, offset):
                depth += 1 if delimiter[0] == "/*" else -1
                if depth == 0:
                    offset = delimiter.end()
                    break
            if depth:
                break
        if match.group("word"):
            yield Token(match["word"], match.start())
        elif match.group("raw"):
            yield Token(match["body"], match.start("body"), True)
        elif match.group("string"):
            opening = match.group().index('"') + 1
            encoded = match.group()[opening:-1]
            yield Token(ESCAPE.sub(decode_escape, encoded), match.start() + opening, True, encoded)


def values(tokens):
    return [t.value for t in tokens]


def groups(tokens):
    stack = []
    end = {}
    for i, token in enumerate(tokens):
        if token.literal:
            continue
        if token.value in OPENERS:
            stack.append(i)
        elif stack and token.value == OPENERS[tokens[stack[-1]].value]:
            end[stack.pop()] = i
    return end


def test_scope(tokens):
    """Select test-only items and resolve ordinary or explicit module paths."""
    end = groups(tokens)
    spans, modules = [], []
    i = 0
    while i + 1 < len(tokens):
        j = i
        selected = False
        explicit = None
        while values(tokens[j:j + 2]) == ["#", "["] and j + 1 in end:
            close = end[j + 1]
            attribute = tokens[j + 2:close]
            attr = values(attribute)
            selected |= (
                attr in (["test"], ["tokio", "::", "test"], ["cfg", "(", "test", ")"])
                or attr[:4] == ["tokio", "::", "test", "("]
                or (attr[:5] == ["cfg", "(", "all", "(", "test"] and attr[5:6] in ([","], [")"]))
            )
            if len(attr) == 3 and attr[:2] == ["path", "="] and attribute[2].literal:
                explicit = attribute[2].value
            j = close + 1
        i = max(i + 1, j)
        if not selected:
            continue
        start = j
        while j < len(tokens) and (tokens[j].literal or tokens[j].value not in ("{", ";")):
            j = end.get(j, j) + 1
        if j == len(tokens):
            continue
        if tokens[j].value == "{" and j in end:
            spans.append((start, end[j] + 1))
        elif j >= start + 2 and tokens[j - 2].value == "mod":
            modules.append((tokens[j - 1].value, explicit))
        else:
            spans.append((start, j))
    return spans, modules


def shell_argv(script):
    """Inspect simple shell commands in literal lines and pipelines."""
    for line, text in enumerate(script.split("\n")):
        pieces = []
        offset = 0
        while offset < len(text):
            token = SHELL_TOKEN.match(text, offset)
            if token is None:
                # The rest of the line is not a complete simple command.
                pieces.clear()
                break
            if token.lastgroup == "word" and token[0].startswith("#"):
                break
            if token.lastgroup != "space":
                pieces.append((token.lastgroup, token[0]))
            offset = token.end()
        group = []
        redirected = False
        for kind, piece in [*pieces, ("separator", ";")]:
            if kind == "redirect":
                redirected = True
                continue
            if kind == "word":
                if not redirected:
                    group.extend(shlex.split(piece))
                redirected = False
                continue
            redirected = False
            while group and (
                group[0] in SHELL_PREFIXES or ASSIGNMENT.match(group[0])
            ):
                group.pop(0)
            if group:
                yield line, group
            group = []


def literal_args(tokens):
    """Keep unknown array elements in their original argv positions."""
    if values(tokens[:1]) == ["&"]:
        tokens = tokens[1:]
    if values(tokens[:1]) != ["["] or values(tokens[-1:]) != ["]"]:
        return []
    end = groups(tokens)
    args = []
    i = 1
    while i < len(tokens) - 1:
        start = i
        while i < len(tokens) - 1 and (tokens[i].literal or tokens[i].value != ","):
            i = end.get(i, i) + 1
        literal = i == start + 1 and tokens[start].literal
        args.append(tokens[start] if literal else None)
        i += 1
    return args


def strip_trailing_comma(tokens):
    if tokens and not tokens[-1].literal and tokens[-1].value == ",":
        return tokens[:-1]
    return tokens


def embedded_shell(token):
    # A decoded newline may have been written as an escape on the same line.
    if token.encoded is None:
        starts = [0, *(match.end() for match in re.finditer("\n", token.value))]
    else:
        starts = [0, *(
            match.end() for match in STRING_NEWLINE.finditer(token.encoded)
            if match[0] == "\n" or decode_escape(match) == "\n"
        )]
    for line, argv in shell_argv(token.value):
        yield token.offset + starts[line], argv


def rust_argv(tokens):
    end = groups(tokens)
    for i, token in enumerate(tokens):
        if token.literal and SHEBANG.match(token.value):
            yield from embedded_shell(token)
        if token.literal or values(tokens[i:i + 4]) != ["Command", "::", "new", "("]:
            continue
        j = end.get(i + 3)
        if j is None:
            continue
        constructor = strip_trailing_comma(tokens[i + 4:j])
        if len(constructor) != 1 or not constructor[0].literal:
            continue
        executable = constructor[0].value
        arguments = []
        j += 1
        while j + 2 < len(tokens) and tokens[j].value == "." and j + 2 in end:
            method = tokens[j + 1].value
            close = end[j + 2]
            items = strip_trailing_comma(tokens[j + 3:close])
            if method == "arg":
                arguments.append(items[0] if len(items) == 1 and items[0].literal else None)
            elif method == "args":
                arguments.extend(literal_args(items))
            j = close + 1
        argv = [executable, *(arg.value if arg is not None else None for arg in arguments)]
        command, args = normalize(argv)
        if command in SHELLS:
            shell_args = arguments[len(arguments) - len(args):]
            for flag, script in zip(shell_args, shell_args[1:]):
                if flag is None or not flag.value.startswith("-") or flag.value == "--":
                    break
                if flag.value == "-c":
                    if script is not None and not SHEBANG.match(script.value):
                        yield from embedded_shell(script)
                    break
        else:
            yield token.offset, argv


def normalize(argv):
    command = Path(argv[0]).name
    if command == "busybox" and len(argv) > 1 and argv[1] is not None:
        return Path(argv[1]).name, argv[2:]
    return command, argv[1:]


def takes_next_value(arg, value_options):
    if SHORT_OPTIONS.fullmatch(arg):
        for index, short in enumerate(arg[1:], start=2):
            if "-" + short in value_options:
                # The rest of the same word is an attached value.
                return index == len(arg)
    return arg in value_options


def flags(argv):
    command, args = normalize(argv)
    if command == "kill":
        if "--" in args:
            yield command, "--"
        return
    values_required = VALUE_OPTIONS.get(command, ())
    take_value = False
    options = True
    for arg in args:
        if take_value:
            take_value = False
            continue
        if arg is None:
            continue
        if options and arg == "--":
            options = False
        elif options and values_required and takes_next_value(arg, values_required):
            take_value = True
        elif command == "date" and arg.startswith("+"):
            if any(match[0] != "%%" for match in DATE_DIRECTIVE.finditer(arg)):
                yield command, "%N"
        elif options and command != "date":
            name = arg.partition("=")[0]
            flag = name if name in LONG_RULES else arg
            if (command, flag) in RULES:
                yield command, flag


def inventory(root):
    listed = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "src", "tests"],
        cwd=root,
    )
    return [Path(os.fsdecode(path)) for path in listed.split(b"\0") if path]


def read_source(root, path):
    """Open only regular files, without following a symlink at any component."""
    try:
        with ExitStack() as opened:
            directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            opened.callback(os.close, directory)
            for name in path.parts[:-1]:
                directory = os.open(
                    name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory,
                )
                opened.callback(os.close, directory)
            mode = os.stat(path.name, dir_fd=directory, follow_symlinks=False).st_mode
            if not stat.S_ISREG(mode):
                return None
            file = os.open(
                path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory,
            )
            opened.callback(os.close, file)
            if stat.S_ISREG(os.fstat(file).st_mode):
                with open(file, encoding="utf-8", closefd=False) as source:
                    return source.read()
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as error:
        if error.errno != errno.ELOOP:
            raise ValueError(f"{path}: {error.strerror}") from error
    except UnicodeError as error:
        raise ValueError(f"{path}: {error}") from error
    return None


def scan(root, paths):
    rust_files, test_files = {}, {}
    for path in sorted(set(map(Path, paths))):
        if not path.parts or path.is_absolute() or ".." in path.parts:
            raise ValueError(f"expected a relative inventory path: {path}")
        if path.parts[0] == "src" and path.suffix == ".rs":
            files = rust_files
        elif path.parts[0] == "tests" and path.suffix in {".rs", ".sh", ".bash"}:
            files = test_files
        else:
            continue
        source = read_source(root, path)
        if source is not None:
            files[path] = source
    if not rust_files:
        raise ValueError("empty src Rust inventory")
    if not test_files:
        raise ValueError("empty tests Rust and shell inventory")

    material = {}
    scopes = {}
    external = set()
    for path, source in rust_files.items():
        tokens = list(lex(source))
        material[path] = source, tokens
        scopes[path], modules = test_scope(tokens)
        for name, explicit in modules:
            if explicit:
                choices = [Path(os.path.normpath(path.parent / explicit))]
            else:
                crate_root = path.stem in {"lib", "main", "mod"} or path.parent == Path("src/bin")
                parent = path.parent if crate_root else path.with_suffix("")
                choices = [parent / f"{name}.rs", parent / name / "mod.rs"]
            external.update(p for p in choices if p in rust_files)

    hits = set()
    for path in [*test_files, *rust_files]:
        if path in material:
            source, tokens = material[path]
            regions = [(0, len(tokens))] if path in external else scopes[path]
            if not regions:
                continue
        else:
            source = test_files[path]
            tokens = list(lex(source)) if path.suffix == ".rs" else []
            regions = [(0, len(tokens))]
        newline_offsets = [m.start() for m in re.finditer("\n", source)]
        if path.suffix == ".rs":
            commands = (entry for lo, hi in regions for entry in rust_argv(tokens[lo:hi]))
        else:
            starts = [0, *(offset + 1 for offset in newline_offsets)]
            commands = ((starts[line], argv) for line, argv in shell_argv(source))
        for offset, argv in commands:
            line_number = bisect_right(newline_offsets, offset - 1) + 1
            for command, option in flags(argv):
                hits.add((str(path), line_number, command, option))
    return sorted(hits)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    try:
        hits = scan(root, inventory(root))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"GNU command lint: {error}", file=sys.stderr)
        return 2
    for path, line, command, rule in hits:
        print(f"{path}:{line}: {command} {rule}: {RULES[command, rule]}")
    return int(bool(hits))


if __name__ == "__main__":
    sys.exit(main())
