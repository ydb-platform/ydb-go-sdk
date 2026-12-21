import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


@unittest.skipUnless(shutil.which("towncrier"), "requires Towncrier")
class ChangelogTests(unittest.TestCase):
    def test_release_consumes_only_pending_fragments(self):
        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            fragments = repo / "changelog.d"
            fragments.mkdir()
            shutil.copy(root / "towncrier.toml", repo)
            shutil.copy(root / "changelog.d/template.md", fragments)
            history = "## v3.0.0\n* Initial release\n"
            changelog = repo / "CHANGELOG.md"
            changelog.write_text(history)
            (fragments / "123.feature.md").write_text("Added topic metrics\n")
            (fragments / "456.bugfix.md").write_text("Fixed topic reconnect")
            subprocess.run(["git", "init", "--quiet"], cwd=repo, check=True)
            subprocess.run(["git", "add", "."], cwd=repo, check=True)

            build = ["towncrier", "build", "--version", "v3.1.0"]
            draft = subprocess.check_output([*build, "--draft"], cwd=repo, text=True)
            self.assertEqual(draft.strip(), (
                "## v3.1.0\n\n### Features\n\n* Added topic metrics\n\n"
                "### Bug fixes\n\n* Fixed topic reconnect"
            ))
            self.assertEqual(changelog.read_text(), history)

            subprocess.run([*build, "--yes"], cwd=repo, check=True)
            self.assertEqual(changelog.read_text(), draft.rstrip() + "\n\n" + history)
            self.assertEqual(list(fragments.iterdir()), [fragments / "template.md"])
            subprocess.run(["git", "diff", "--exit-code"], cwd=repo, check=True)


if __name__ == "__main__":
    unittest.main()
