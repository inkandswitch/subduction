"""Tests for js-release.py. CI runs them in test-js-package.yml.

Run locally with: python3 scripts/test_js_release.py
"""

import importlib.util
import io
import json
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).with_name("js-release.py")
spec = importlib.util.spec_from_file_location("js_release", SCRIPT)
js_release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(js_release)


def tarball(directory, manifest):
    path = Path(directory) / "package.tgz"
    data = json.dumps(manifest).encode()
    with tarfile.open(path, "w:gz") as archive:
        info = tarfile.TarInfo("package/package.json")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    return path


class ParseTag(unittest.TestCase):
    def test_every_package_round_trips(self):
        for package in js_release.PACKAGES.values():
            for version in ("0.1.0", "1.20.3", "0.25.0-rc.1"):
                with self.subTest(package=package.key, version=version):
                    self.assertEqual(
                        js_release.parse_tag(package.tag_prefix + version),
                        (package, version),
                    )

    def test_rejects_other_tags(self):
        for tag in (
            "subduction-js-v0.24",
            "subduction-js-v0.24.0+build",
            "subduction-js-v01.0.0",
            "subduction_core-v0.19.0",
            "v0.24.0",
        ):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                js_release.parse_tag(tag)


class DistTags(unittest.TestCase):
    def test_main_releases_use_latest_and_next(self):
        self.assertEqual(js_release.release_dist_tag("0.25.0", True, ["main"]), "latest")
        self.assertEqual(js_release.release_dist_tag("0.25.0-rc.1", True, ["main"]), "next")
        self.assertEqual(js_release.release_dist_tag("0.25.0-watch.1", True, ["main", "watch"]), "next")

    def test_branch_prereleases_use_their_first_identifier(self):
        for version, dist_tag in (
            ("0.25.0-watch.1", "watch"),
            ("0.25.0-load-and-watch.3", "load-and-watch"),
            ("0.25.0-rc.1", "rc"),
            ("0.25.0-xmas", "xmas"),
            ("0.25.0-a1", "a1"),
        ):
            with self.subTest(version=version):
                self.assertEqual(js_release.release_dist_tag(version, False, ["feature"]), dist_tag)

    def test_branch_releases_must_be_valid_prereleases(self):
        for version in (
            "0.25.0",  # stable releases come from main only
            "0.25.0-1",  # numeric identifier
            "0.25.0-x.1",  # a SemVer range, which npm rejects as a dist-tag
            "0.25.0-v2",
            "0.25.0-vx",
            "0.25.0-Watch.1",
            "0.25.0--watch",
            "0.25.0-next.1",  # dist-tags of main
            "0.25.0-latest",
        ):
            with self.subTest(version=version), self.assertRaises(ValueError):
                js_release.release_dist_tag(version, False, ["feature"])

    def test_refuses_a_commit_on_no_branch(self):
        with self.assertRaises(ValueError):
            js_release.release_dist_tag("0.25.0-watch.1", False, [])

    def test_possible_dist_tags(self):
        self.assertEqual(js_release.possible_dist_tags("0.25.0"), ["latest"])
        self.assertEqual(js_release.possible_dist_tags("0.25.0-watch.1"), ["next", "watch"])
        self.assertEqual(js_release.possible_dist_tags("0.25.0-1"), ["next"])


class CommitBranches(unittest.TestCase):
    """Run against a real repository laid out as actions/checkout leaves it."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.git("init", "--quiet")
        self.main = self.commit("main")
        self.feature = self.commit("feature")
        self.git("update-ref", "refs/remotes/origin/main", self.main)
        self.git("update-ref", "refs/remotes/origin/feature", self.feature)
        self.git("symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")

    def tearDown(self):
        self.directory.cleanup()

    def git(self, *args):
        env = {
            **os.environ,
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        }
        result = subprocess.run(
            ["git", *args], cwd=self.root, env=env, check=True, stdout=subprocess.PIPE, text=True
        )
        return result.stdout.strip()

    def commit(self, message):
        self.git("commit", "--quiet", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def at(self, commit):
        self.git("checkout", "--quiet", "--detach", commit)
        return js_release.commit_branches(self.root)

    def test_a_commit_on_main(self):
        self.assertEqual(self.at(self.main), (True, ["feature", "main"]))

    def test_a_commit_on_another_branch(self):
        self.assertEqual(self.at(self.feature), (False, ["feature"]))

    def test_a_commit_on_no_branch(self):
        self.at(self.feature)
        self.assertEqual(self.at(self.commit("dangling")), (False, []))

    def test_a_missing_main_is_an_error(self):
        self.git("update-ref", "-d", "refs/remotes/origin/HEAD")
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        with self.assertRaises(subprocess.CalledProcessError):
            self.at(self.feature)


class PlanManifestUpdates(unittest.TestCase):
    package = js_release.PACKAGES["subduction"]

    def originals(self, workspace_line):
        return {
            self.package.package_json: b'{\n  "name": "@automerge/subduction",\n  "version": "0.24.0"\n}\n',
            self.package.crate_toml: b'[package]\nname = "subduction_wasm"\nversion = "0.24.0"\n',
            js_release.WORKSPACE_TOML: workspace_line.encode(),
        }

    def test_edits_only_the_version_fields(self):
        updates = js_release.plan_manifest_updates(
            self.originals(
                'subduction_wasm = { version = "0.24.0", path = "subduction_wasm" }\n'
                'subduction_wasm_bootstrap = { version = "0.24.0", path = "x" }\n'
            ),
            self.package,
            "0.24.0",
            "0.25.0",
        )
        self.assertIn(b'"version": "0.25.0"', updates[self.package.package_json])
        self.assertIn(b'version = "0.25.0"', updates[self.package.crate_toml])
        self.assertEqual(
            updates[js_release.WORKSPACE_TOML].decode(),
            'subduction_wasm = { version = "0.25.0", path = "subduction_wasm" }\n'
            'subduction_wasm_bootstrap = { version = "0.24.0", path = "x" }\n',
        )

    def test_refuses_when_a_field_is_missing(self):
        with self.assertRaises(ValueError):
            js_release.plan_manifest_updates(
                self.originals("other = { version = \"0.24.0\" }\n"),
                self.package,
                "0.24.0",
                "0.25.0",
            )


class CheckTarball(unittest.TestCase):
    package = js_release.PACKAGES["sedimentree"]

    def test_accepts_the_tagged_package(self):
        with tempfile.TemporaryDirectory() as directory:
            path = tarball(directory, {"name": "@automerge/sedimentree", "version": "0.18.0"})
            js_release.check_tarball(path, self.package, "0.18.0")

    def test_rejects_another_package_or_version(self):
        manifests = (
            {"name": "@automerge/subduction", "version": "0.18.0"},
            {"name": "@automerge/sedimentree", "version": "0.18.1"},
        )
        for manifest in manifests:
            with self.subTest(manifest=manifest), tempfile.TemporaryDirectory() as directory:
                with self.assertRaises(ValueError):
                    js_release.check_tarball(tarball(directory, manifest), self.package, "0.18.0")


class RepoManifests(unittest.TestCase):
    """The package table matches the repo, so a typo fails on the PR, not at release."""

    def test_every_package_is_consistent(self):
        root = SCRIPT.resolve().parents[1]
        for package in js_release.PACKAGES.values():
            with self.subTest(package=package.key):
                version = js_release.read_json(root / package.package_json)["version"]
                js_release.validate_manifests(root, package, version)


class Publish(unittest.TestCase):
    def publish(self, tag, dist_tag, published=()):
        """Publish from a relative `npm-artifacts/package.tgz`, as CI does."""
        version = tag.rsplit("-js-v", 1)[1]
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(
            js_release, "published_versions", return_value=published
        ), mock.patch.object(js_release.subprocess, "run") as run:
            artifacts = Path(directory) / "npm-artifacts"
            artifacts.mkdir()
            tarball(artifacts, {"name": "@automerge/sedimentree", "version": version})
            previous = Path.cwd()
            os.chdir(directory)
            try:
                js_release.publish_release(tag, "npm-artifacts/package.tgz", dist_tag)
            finally:
                os.chdir(previous)
        return run

    def test_passes_npm_an_absolute_path_and_the_prerelease_tag(self):
        for dist_tag in ("next", "rc"):
            with self.subTest(dist_tag=dist_tag):
                run = self.publish("sedimentree-js-v0.18.0-rc.1", dist_tag)
                argv = run.call_args.args[0]
                # A relative `dir/file.tgz` would be read as GitHub `user/repo` shorthand.
                self.assertTrue(Path(argv[2]).is_absolute())
                self.assertEqual(argv[argv.index("--tag") + 1], dist_tag)

    def test_stable_releases_use_npms_default_tag(self):
        argv = self.publish("sedimentree-js-v0.18.0", "latest").call_args.args[0]
        self.assertNotIn("--tag", argv)

    def test_refuses_a_dist_tag_validate_could_not_choose(self):
        for tag, dist_tag in (
            ("sedimentree-js-v0.18.0", "next"),
            ("sedimentree-js-v0.18.0-rc.1", "latest"),
            ("sedimentree-js-v0.18.0-rc.1", "watch"),
            ("sedimentree-js-v0.18.0-1", "1"),
        ):
            with self.subTest(tag=tag, dist_tag=dist_tag), self.assertRaises(ValueError):
                self.publish(tag, dist_tag)

    def test_skips_a_published_version(self):
        run = self.publish("sedimentree-js-v0.18.0", "latest", published=["0.18.0"])
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
