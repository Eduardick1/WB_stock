import hashlib
import json
import unittest

from tools.check_project import ROOT, check_git_patterns, check_sources, temporary_workspace


class ProjectGuardTests(unittest.TestCase):
    def test_git_ignores_private_canaries_but_keeps_public_sources(self):
        self.assertTrue(check_git_patterns())

    def test_canonical_sources_preserve_original_bytes(self):
        self.assertTrue(check_sources())

    def test_modified_source_is_detected_without_overwriting_it(self):
        with temporary_workspace() as root:
            (root / "docs/source").mkdir(parents=True)
            source = root / "docs/source/brief.md"
            source.write_bytes(b"changed")
            manifest = {"files": [{"path": "docs/source/brief.md", "sha256": hashlib.sha256(b"original").hexdigest()}]}
            (root / "docs/source/manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            self.assertFalse(check_sources(root))
            self.assertEqual(source.read_bytes(), b"changed")
