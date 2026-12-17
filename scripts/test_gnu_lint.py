import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

import gnu_lint


class GnuLintTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.paths = set()
        self.write("src/lib.rs", "fn production() {}\n")

    def write(self, name, source):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(source).lstrip("\n"), encoding="utf-8")
        self.paths.add(name)
        return path

    def scan(self):
        return gnu_lint.scan(self.root, self.paths)

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def install_cli(self):
        path = self.root / "scripts/gnu_lint.py"
        path.parent.mkdir()
        shutil.copyfile(gnu_lint.__file__, path)
        return path

    def cli(self, path):
        return subprocess.run(
            [sys.executable, os.fspath(path)], cwd=self.root,
            capture_output=True, text=True, check=False,
        )

    def test_multiline_crash_command(self):
        source = """
            fn crash() {
                let result = tokio::process::Command::new("kill")
                    .args(["-KILL", "--", &pid.to_string()])
                    .status().await;
            }
        """
        name = "tests/named_sessions/invite_join.rs"
        self.write(name, source)
        self.assertEqual(self.scan(), [(name, 2, "kill", "--")])
        self.write(name, source.replace('"--", ', ""))
        self.assertEqual(self.scan(), [])

    def test_option_terminators_and_values(self):
        shell = "tests/options.bash"
        self.write(shell, """
            grep -- -P
            grep -e -P
            grep -f -P
            busybox grep -- -P
            sort -- --parallel=2
            sort -o --parallel=2
            mktemp -- --suffix=XXX
            mktemp -p --suffix=XXX
            grep -P=x
            find -printf=x
            grep -P pat
            grep -e -- -P
            sort --parallel=2
            mktemp --suffix=.log
            grep --regexp=one -P
            grep --file -P
            sort --output --parallel=2
            sort -T --parallel=2
            sort --temporary-directory --parallel=2
            grep -e '|' -P
            grep pat > -P
            echo 'ordinary text' # ignored; grep -P pat
            date %N
            grep -ie -P
            sort -uo --parallel=2
            mktemp -dp --suffix=XXX
            grep -iepat -P
        """)
        rust = "tests/argv.rs"
        self.write(rust, """
            fn commands() {
                Command::new("grep").args(["--", "-P"]);
                Command::new("grep").arg("-e").arg("-P");
                Command::new("grep").args(["-e", pattern, "-P"]);
                Command::new("grep").arg("-f").arg(file).arg("-P");
                Command::new("/bin/busybox").args(["grep", "-e", "--", "-P"]);
                Command::new("grep",).arg("-epat").arg("-P",);
            }
        """)
        self.assertEqual(self.scan(), [
            (rust, 4, "grep", "-P"),
            (rust, 5, "grep", "-P"),
            (rust, 6, "grep", "-P"),
            (rust, 7, "grep", "-P"),
            (shell, 11, "grep", "-P"),
            (shell, 12, "grep", "-P"),
            (shell, 13, "sort", "--parallel"),
            (shell, 14, "mktemp", "--suffix"),
            (shell, 15, "grep", "-P"),
            (shell, 20, "grep", "-P"),
            (shell, 27, "grep", "-P"),
        ])

    def test_find_patterns_consume_the_next_word(self):
        shell = "tests/find.sh"
        self.write(shell, """
            find . -name '-printf'
            find . -name -- -printf '%f'
            busybox find . -path '-printf'
            busybox find . -path -- -printf '%f'
        """)
        rust = "tests/find.rs"
        self.write(rust, """
            fn commands() {
                Command::new("find").args([".", "-path", "-printf"]);
                Command::new("find").args([".", "-path"]).arg(pattern).args(["-printf", "%f"]);
            }
        """)
        self.assertEqual(self.scan(), [
            (rust, 3, "find", "-printf"),
            (shell, 2, "find", "-printf"),
            (shell, 4, "find", "-printf"),
        ])

    def test_date_formats_and_parameterized_tokio_test(self):
        src = "src/client/uploads.rs"
        self.write(src, """
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn fixture() { Command::new("grep").args(["-P", "pat"]); }
            fn production() { Command::new("grep").args(["-P", "pat"]); }
        """)
        shell = "tests/date.sh"
        self.write(shell, """
            date +%%%N
            date +%%N
            busybox date +%s%3N
        """)
        self.assertEqual(self.scan(), [
            (src, 2, "grep", "-P"),
            (shell, 1, "date", "%N"),
            (shell, 3, "date", "%N"),
        ])

    def test_scopes_and_embedded_scripts(self):
        self.write("src/lib.rs", """
            #[cfg(test)]
            mod local;
            #[path = "fixtures/explicit.rs"]
            #[cfg(all(test, unix))]
            mod explicit;
        """)
        local = "src/local.rs"
        self.write(local, """
            #[test]
            fn also_selected() { Command::new("grep").arg("-P"); }
            fn helper() { Command::new("mktemp").arg("--suffix=.log"); }
        """)
        explicit = "src/fixtures/explicit.rs"
        self.write(explicit, 'fn helper() { Command::new("sort").arg("--parallel=2"); }')
        self.write("src/production.rs", """
            #[cfg(testing)]
            fn production() { Command::new("grep").arg("-P"); }
            #[cfg(all(testing, unix))]
            fn also_production() { Command::new("sort").arg("--parallel=2"); }
        """)
        shell = "tests/support/check.sh"
        self.write(shell, r"""
            #!/bin/sh
            busybox find . -printf '%f\n'
        """)
        rust = "tests/shell.rs"
        self.write(rust, r'''
            const QUEUE: &str = r#"#!/bin/sh
            n=$(cat "$QUEUE/next"); echo $((n + 1)) > "$QUEUE/next"
            name=$(printf '%06d' "$n")
            date +%s%N > "$QUEUE/$name.at"
            printf '%s' "$5" > "$QUEUE/.$name"
            mv "$QUEUE/.$name" "$QUEUE/$name.airc"
            "#;
            fn commands() {
                Command::new("sh").arg("-c").arg(r#"echo hello | grep -P 'a+'"#);
                Command::new("busybox").args(["sh", "-c", "echo hello\nsort --parallel=2"]);
                Command::new("sh").arg("-c").arg(r#"#!/bin/sh
            mktemp --suffix=.log
            "#);
            }
        ''')
        self.assertEqual(self.scan(), [
            (explicit, 1, "sort", "--parallel"),
            (local, 2, "grep", "-P"),
            (local, 3, "mktemp", "--suffix"),
            (rust, 4, "date", "%N"),
            (rust, 9, "grep", "-P"),
            (rust, 10, "sort", "--parallel"),
            (rust, 12, "mktemp", "--suffix"),
            (shell, 2, "find", "-printf"),
        ])

    def test_clean_fixture(self):
        self.write("src/lib.rs", 'fn production() { Command::new("grep").arg("-P"); }')
        self.write("tests/clean.rs", r'''
            // Command::new("grep").arg("-P");
            /* Nested /* comment */ with Command::new("find").arg("-printf"); */
            fn fixture() { Command::new("unrelated").arg("--"); }
            const QUEUE: &str = r#"#!/bin/sh
            echo "date +%s%N"
            date +%%N
            sed -i -e s/old/new/ file
            readlink -f file
            stat -c %s file
            python3 -I -S -c 'import time; print(time.time_ns())' > "$QUEUE/$name.at" || exit 1
            "#;
        ''')
        self.assertEqual(self.scan(), [])

    def test_cli_status_and_worktree_inventory(self):
        self.git("init", "--quiet")
        self.write(".gitignore", "/tests/ignored.sh\n")
        kept = self.write("tests/kept.sh", "grep -P private-pattern\n")
        gone = self.write("tests/gone.sh", "sort --parallel=2\n")
        nested = self.write("tests/nested/gone.sh", "find . -printf secret\n")
        self.git("add", "src/lib.rs", "tests")
        gone.unlink()
        nested.unlink()
        nested.parent.rmdir()
        self.write("tests/ignored.sh", "grep -P ignored-pattern\n")
        outside = self.write("outside/gone.sh", "find . -printf secret\n")
        (self.root / "tests/link.sh").symlink_to(outside)
        nested.parent.symlink_to(outside.parent, target_is_directory=True)
        new = self.write("tests/new.sh", "sort --parallel=2\n")
        script = self.install_cli()

        result = self.cli(script)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertEqual(result.stdout, (
            "tests/kept.sh:1: grep -P: use grep -E or a portable pattern\n"
            "tests/new.sh:1: sort --parallel: omit the parallelism option\n"
        ))

        # A tracked file is read from the worktree, so it can already be fixed
        # before staging. Ignored and symlinked files still contribute no hits.
        kept.write_text("grep -E visible-pattern\n", encoding="utf-8")
        new.unlink()
        result = self.cli(script)
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, "", ""))

        kept.write_bytes(b"\xff")
        result = self.cli(script)
        self.assertEqual((result.returncode, result.stdout), (2, ""))
        self.assertIn("tests/kept.sh:", result.stderr)

        kept.unlink()
        result = self.cli(script)
        self.assertEqual((result.returncode, result.stdout), (2, ""))
        self.assertEqual(result.stderr, "GNU command lint: empty tests Rust and shell inventory\n")

    def test_cli_fails_on_inventory_error(self):
        script = self.install_cli()
        result = self.cli(script)
        self.assertEqual((result.returncode, result.stdout), (2, ""))
        self.assertIn("GNU command lint:", result.stderr)


if __name__ == "__main__":
    unittest.main()
