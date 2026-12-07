"""Synthetic tests for archive-bound container scanning and promotion."""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / ".github/actions/container-security/container-security.sh"
PLATFORMS = "linux/amd64,linux/arm64"


def add_bytes(archive: tarfile.TarFile, name: str, content: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(content)
    info.mode = 0o644
    info.mtime = 0
    archive.addfile(info, io.BytesIO(content))


def write_oci_archive(path: Path, platforms: tuple[str, ...] = ("linux/amd64", "linux/arm64")) -> str:
    children = []
    for platform in platforms:
        os_name, architecture, *variant = platform.split("/")
        child = {
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": "sha256:" + hashlib.sha256(platform.encode()).hexdigest(),
            "size": 1,
            "platform": {"os": os_name, "architecture": architecture},
        }
        if variant:
            child["platform"]["variant"] = variant[0]
        children.append(child)

    image_index = json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": children,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    image_digest = "sha256:" + hashlib.sha256(image_index).hexdigest()
    outer_index = json.dumps(
        {
            "schemaVersion": 2,
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.index.v1+json",
                    "digest": image_digest,
                    "size": len(image_index),
                    "annotations": {"org.opencontainers.image.ref.name": "latest"},
                }
            ],
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()

    with tarfile.open(path, "w") as archive:
        add_bytes(archive, "oci-layout", b'{"imageLayoutVersion":"1.0.0"}')
        add_bytes(archive, "index.json", outer_index)
        add_bytes(archive, f"blobs/sha256/{image_digest[7:]}", image_index)
    return image_digest


class ContainerSecurityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.report = self.root / "report"
        self.archive = Path(f"{self.report}.oci.tar")
        self.image_digest = write_oci_archive(self.archive)
        self.oras_log = self.root / "oras.log"
        self.gh_output = self.root / "github-output"

        self.syft = self.root / "syft"
        self.syft.write_text(
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "printf '%s\\n' \"$2\" >> \"$SYFT_SOURCE_LOG\"\n"
            "if [[ ${FAKE_SYFT_FAIL:-false} == true ]]; then exit 7; fi\n"
            "if [[ ${FAKE_SYFT_MUTATE:-false} == true ]]; then printf changed >> \"$SECURITY_ARCHIVE\"; fi\n"
            "for arg in \"$@\"; do\n"
            "  if [[ $arg == syft-json=* ]]; then printf '{\"artifacts\":[]}\\n' > \"${arg#syft-json=}\"; fi\n"
            "done\n"
        )
        self.grype = self.root / "grype"
        self.grype.write_text(
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "printf '%s\\n' \"$*\" >> \"$GRYPE_LOG\"\n"
            "for ((i=1; i<=$#; i++)); do\n"
            "  if [[ ${!i} == --file ]]; then j=$((i+1)); printf '{\"matches\":[]}\\n' > \"${!j}\"; fi\n"
            "done\n"
            "if [[ ${FAKE_GRYPE_FAIL:-false} == true ]]; then exit 2; fi\n"
        )
        self.oras = self.root / "oras"
        self.oras.write_text(
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "printf '%s\\n' \"$*\" >> \"$ORAS_LOG\"\n"
            "if [[ $1 == manifest && $2 == fetch ]]; then printf '{\"digest\":\"%s\"}\\n' \"$ORAS_DIGEST\"; fi\n"
        )
        for tool in (self.syft, self.grype, self.oras):
            tool.chmod(0o755)

        self.grype_log = self.root / "grype.log"
        self.syft_source_log = self.root / "syft-source.log"
        self.env = os.environ.copy()
        self.env.update(
            {
                "SECURITY_REPORT_DIRECTORY": str(self.report),
                "SECURITY_PUBLISH": "true",
                "SECURITY_RELEASE_TAGS": "ghcr.io/example/relay:1.2.3\nghcr.io/example/relay:latest",
                "SECURITY_ARCHIVE": str(self.archive),
                "SECURITY_PLATFORMS": PLATFORMS,
                "SYFT_CMD": str(self.syft),
                "GRYPE_CMD": str(self.grype),
                "ORAS_CMD": str(self.oras),
                "ORAS_LOG": str(self.oras_log),
                "ORAS_DIGEST": self.image_digest,
                "GRYPE_LOG": str(self.grype_log),
                "SYFT_SOURCE_LOG": str(self.syft_source_log),
                "GITHUB_OUTPUT": str(self.gh_output),
            }
        )
        self.run_action("prepare")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def run_action(self, action: str, *, success: bool = True, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            ["bash", str(SCRIPT), action],
            cwd=ROOT,
            env=env or self.env,
            text=True,
            capture_output=True,
            check=False,
        )
        if success and result.returncode != 0:
            self.fail(f"{action} failed ({result.returncode}):\n{result.stdout}\n{result.stderr}")
        if not success and result.returncode == 0:
            self.fail(f"{action} unexpectedly succeeded:\n{result.stdout}")
        return result

    def scan(self, *, success: bool = True, **overrides: str) -> subprocess.CompletedProcess[str]:
        env = self.env.copy()
        env.update(overrides)
        self.run_action("prepare-scan", env=env)
        env["SECURITY_SCAN_SNAPSHOT"] = str(self.report / "scan-snapshot.oci.tar")
        platforms = env["SECURITY_PLATFORMS"].split(",")
        for platform in platforms:
            suffix = platform.replace("/", "-")
            (self.report / f"{suffix}.syft.json").write_text('{"artifacts":[]}\n')
            (self.report / f"{suffix}.grype.json").write_text('{"matches":[]}\n')
        default_gate = "".join(f"{platform} PASS\n" for platform in platforms)
        (self.report / "gate.txt").write_text(env.get("FAKE_COMMON_GATE", default_gate))
        if env.get("FAKE_ARCHIVE_MUTATE") == "true":
            with self.archive.open("ab") as archive:
                archive.write(b"changed during scan")
        if env.get("FAKE_SNAPSHOT_MUTATE") == "true":
            snapshot = self.report / "scan-snapshot.oci.tar"
            replacement = snapshot.with_suffix(".changed")
            replacement.write_bytes(snapshot.read_bytes() + b"changed during scan")
            replacement.replace(snapshot)
        return self.run_action("seal", success=success, env=env)

    def publish(self, *, success: bool = True) -> subprocess.CompletedProcess[str]:
        return self.run_action("publish", success=success)

    def test_prepare_exports_only_to_named_local_oci_archive(self) -> None:
        outputs = dict(line.split("=", 1) for line in self.gh_output.read_text().splitlines())
        self.assertEqual(outputs["archive"], str(self.archive))
        self.assertEqual(
            outputs["exporter"],
            f"type=oci,dest={self.archive},name=security-scan",
        )
        self.assertNotIn("push", outputs["exporter"])

    def test_prepare_accepts_metadata_whitespace_and_rejects_invalid_tags(self) -> None:
        env = self.env.copy()
        env["SECURITY_RELEASE_TAGS"] = "\n " + self.env["SECURITY_RELEASE_TAGS"] + "\n\n"
        self.run_action("prepare", env=env)
        self.assertEqual((self.report / "release-tags.txt").read_text().splitlines(), self.env["SECURITY_RELEASE_TAGS"].splitlines())
        for tags in ("\n \n", "ghcr.io/example/relay:latest\nghcr.io/example/relay:latest", "not-a-registry-tag"):
            env["SECURITY_RELEASE_TAGS"] = tags
            self.run_action("prepare", success=False, env=env)

    def test_prepare_scan_creates_checksum_verified_read_only_commons_snapshot(self) -> None:
        self.run_action("prepare-scan")
        snapshot = self.report / "scan-snapshot.oci.tar"
        self.assertTrue(snapshot.is_file())
        self.assertEqual(snapshot.stat().st_mode & 0o222, 0)
        self.assertEqual(hashlib.sha256(snapshot.read_bytes()).hexdigest(), hashlib.sha256(self.archive.read_bytes()).hexdigest())
        outputs = dict(line.split("=", 1) for line in self.gh_output.read_text().splitlines())
        self.assertEqual(outputs["snapshot"], str(snapshot))
        action = (ROOT / ".github/actions/container-security/action.yml").read_text()
        self.assertIn("javaDevJT/actions-commons/actions/container-security@main", action)
        self.assertIn("phase: scan", action)
        self.assertIn("profile: anchore-syft-0.24.3-grype-7.4.2-upload-7.0.1-caller-retention", action)
        self.assertIn("image: oci-archive:${{ steps.scan_snapshot.outputs.snapshot }}", action)

    def test_syft_failure_leaves_no_publishable_pass_receipt(self) -> None:
        self.scan(success=False, FAKE_COMMON_GATE="linux/amd64 FAIL\nlinux/arm64 PASS\n")
        self.assertFalse((self.report / "scanned-archive.sha256").exists())
        self.assertEqual((self.report / "gate.txt").read_text(), "FAIL linux/amd64\nPASS linux/arm64\n")
        self.publish(success=False)
        self.assertFalse(self.oras_log.exists())

    def test_grype_high_gate_failure_does_not_promote(self) -> None:
        self.scan(success=False, FAKE_COMMON_GATE="linux/amd64 PASS\nlinux/arm64 FAIL\n")
        self.assertFalse((self.report / "scanned-archive.sha256").exists())
        self.publish(success=False)
        self.assertFalse(self.oras_log.exists())

    def test_archive_modification_during_scan_fails_closed(self) -> None:
        self.scan(success=False, FAKE_ARCHIVE_MUTATE="true")
        self.assertIn("FAIL archive-integrity", (self.report / "gate.txt").read_text())
        self.publish(success=False)
        self.assertFalse(self.oras_log.exists())

    def test_snapshot_modification_during_scan_fails_closed(self) -> None:
        self.scan(success=False, FAKE_SNAPSHOT_MUTATE="true")
        self.assertIn("FAIL archive-integrity", (self.report / "gate.txt").read_text())
        self.publish(success=False)
        self.assertFalse(self.oras_log.exists())

    def test_seal_rejects_incomplete_duplicate_extra_or_reordered_commons_rows(self) -> None:
        for gate in (
            "linux/amd64 PASS\n",
            "linux/amd64 PASS\nlinux/amd64 PASS\n",
            "linux/amd64 PASS\nlinux/arm64 PASS\nlinux/arm/v7 PASS\n",
            "linux/arm64 PASS\nlinux/amd64 PASS\n",
            "linux/amd64 PASS\nlinux/arm64 FAIL\n",
        ):
            with self.subTest(gate=gate):
                result = self.scan(success=False, FAKE_COMMON_GATE=gate)
                self.assertFalse((self.report / "scanned-archive.sha256").exists())
                self.assertFalse(self.oras_log.exists())
                self.assertNotEqual(result.returncode, 0)

    def test_seal_translates_exact_common_pass_rows_and_binds_archive_evidence(self) -> None:
        self.scan()
        self.assertEqual((self.report / "commons-gate.txt").read_text(), "linux/amd64 PASS\nlinux/arm64 PASS\n")
        self.assertEqual((self.report / "gate.txt").read_text(), "PASS linux/amd64\nPASS linux/arm64\n")
        self.assertEqual((self.report / "scanned-archive.sha256").read_text().strip(), hashlib.sha256(self.archive.read_bytes()).hexdigest())
        self.assertFalse((self.report / "scan-snapshot.oci.tar").exists())

    def test_publish_rejects_missing_extra_duplicate_empty_and_failed_pass_rows(self) -> None:
        self.scan()
        invalid_gates = (
            "PASS linux/amd64\n",
            "PASS linux/amd64\nPASS linux/arm64\nPASS linux/arm/v7\n",
            "PASS linux/amd64\nPASS linux/amd64\n",
            "PASS linux/amd64\n\nPASS linux/arm64\n",
            "PASS linux/amd64\nFAIL linux/arm64\n",
        )
        for gate in invalid_gates:
            with self.subTest(gate=gate):
                self.oras_log.unlink(missing_ok=True)
                (self.report / "gate.txt").write_text(gate)
                self.publish(success=False)
                self.assertFalse(self.oras_log.exists(), "ORAS ran before exact PASS coverage was proven")

    def test_modified_archive_after_scan_is_not_published(self) -> None:
        self.scan()
        with self.archive.open("ab") as archive:
            archive.write(b"changed")
        self.publish(success=False)
        self.assertFalse(self.oras_log.exists())

    def test_downloaded_candidate_preserves_scan_binding(self) -> None:
        self.scan()
        for modified in (False, True):
            with self.subTest(modified=modified):
                destination = self.root / f"download-{modified}"
                destination.mkdir()
                report = destination / "build-1"
                archive = destination / "build-1.oci.tar"
                shutil.copytree(self.report, report)
                shutil.copyfile(self.archive, archive)
                if modified:
                    with archive.open("ab") as output:
                        output.write(b"changed in transit")
                self.oras_log.unlink(missing_ok=True)
                env = {**self.env, "SECURITY_REPORT_DIRECTORY": str(report), "SECURITY_ARCHIVE": str(archive)}
                result = self.run_action("publish", success=not modified, env=env)
                if modified:
                    self.assertIn("OCI archive changed after security scanning", result.stderr)
                    self.assertFalse(self.oras_log.exists())
                else:
                    self.assertEqual(len((report / "published-digests.txt").read_text().splitlines()), 2)

    def test_workflow_waits_for_completed_build_before_publication(self) -> None:
        workflow = (ROOT / ".github/workflows/ci-release.yml").read_text()
        triggers = workflow.split("on:\n", 1)[1].split("\npermissions:\n", 1)[0]
        test = workflow.split("  test:\n", 1)[1].split("  build:\n", 1)[0]
        build = workflow.split("  build:\n", 1)[1].split("  publish:\n", 1)[0]
        publish = workflow.split("  publish:\n", 1)[1]
        publication_job, publication_steps = publish.split("    steps:\n", 1)
        self.assertIn("  pull_request_target:\n", triggers)
        self.assertNotRegex(triggers, r"(?m)^  pull_request:\s*$")
        self.assertIn("github.event.pull_request.head.repo.full_name == github.repository", test)
        self.assertIn("github.actor == 'javaDevJT'", test)
        self.assertIn("github.actor == 'quarterback-ci[bot]' && github.event.pull_request.user.id == 341165314", test)
        self.assertIn("ref: ${{ github.event.pull_request.head.sha || github.sha }}", test)
        self.assertIn("    needs: test\n", build)
        self.assertIn("github.repository == 'javaDevJT/discord-option-tailer'", build)
        self.assertIn("github.ref == 'refs/heads/main'", build)
        self.assertIn("github.event_name != 'pull_request_target'", build)
        self.assertIn("    runs-on: truenas-discord-option-tailer-storage-40g\n", build)
        self.assertIn("      packages: read\n", build)
        self.assertNotIn("packages: write", build)
        self.assertIn("    needs: [test, build]\n", publication_job)
        self.assertIn("github.repository == 'javaDevJT/discord-option-tailer'", publication_job)
        self.assertIn("github.ref == 'refs/heads/main'", publication_job)
        self.assertIn("github.event_name != 'pull_request_target'", publication_job)
        self.assertIn("    runs-on: truenas-discord-option-tailer-storage-11g\n", publication_job)
        self.assertNotRegex(publication_job, r"(?:always|failure|cancelled)\s*\(")
        self.assertNotIn("continue-on-error:", publication_job)
        self.assertNotIn("continue-on-error:", workflow)
        self.assertNotIn("ci-storage-efficiency", workflow)
        self.assertNotIn("container-security.sh publish", build)
        self.assertIn("          push: false\n", build)
        names = re.findall(r"^      - name: (.+)$", build, re.MULTILINE)
        self.assertLess(names.index("Build local image archive"), names.index("Generate SBOM and enforce High/Critical vulnerability gate"))
        self.assertLess(names.index("Generate SBOM and enforce High/Critical vulnerability gate"), names.index("Retain scanned candidate for gated publication"))
        scan_step = build.split("      - name: Generate SBOM and enforce High/Critical vulnerability gate\n", 1)[1].split("      - name:", 1)[0]
        candidate_step = build.split("      - name: Retain scanned candidate for gated publication\n", 1)[1].split("      - name:", 1)[0]
        self.assertIn("archive: ${{ steps.container_security_1.outputs.archive }}", scan_step)
        self.assertIn("${{ steps.container_security_1.outputs.archive }}", candidate_step)
        self.assertIn("retention-days: 1", candidate_step)
        self.assertLess(names.index("Retain scanned candidate for gated publication"), names.index("Remove local OCI candidate and registry credentials"))
        self.assertIn("candidate_artifact_id: ${{ steps.candidate.outputs.artifact-id }}", build)
        self.assertIn("artifact-ids: ${{ needs.build.outputs.candidate_artifact_id }}", publication_steps)
        self.assertIn("digest-mismatch: error", publication_steps)
        self.assertIn("SECURITY_ARCHIVE: ${{ runner.temp }}/container-security/build-1.oci.tar", publication_steps)
        publication = publication_steps.split("      - name: Publish scanned archive only after all gates pass\n", 1)[1].split("      - name:", 1)[0]
        self.assertNotIn("if:", publication)
        self.assertIn("container-security.sh publish", publication)

    def test_workflows_use_commons_build_and_matching_gitleaks_profiles(self) -> None:
        release = (ROOT / ".github/workflows/ci-release.yml").read_text()
        renovate = (ROOT / ".github/workflows/renovate-ci.yml").read_text()
        self.assertIn("uses: javaDevJT/actions-commons/actions/build-image@main", release)
        self.assertNotIn("uses: docker/build-push-action@", release)
        self.assertIn("uses: javaDevJT/actions-commons/actions/gitleaks@main", release)
        self.assertIn("policy_profile: gitleaks-default", release)
        self.assertIn("report_path: ${{ runner.temp }}/gitleaks-report.json", release)
        self.assertIn("uses: javaDevJT/actions-commons/actions/gitleaks@main", renovate)
        self.assertIn("policy_profile: event-range", renovate)
        self.assertIn("findings_gate: step", renovate)
        self.assertIn('run: rm -f -- "$RUNNER_TEMP/gitleaks-report.json"', renovate)

    def test_mismatched_remote_digest_stops_remaining_tags(self) -> None:
        self.scan()
        env = self.env.copy()
        env["ORAS_DIGEST"] = "sha256:" + "f" * 64
        result = self.run_action("publish", success=False, env=env)
        self.assertIn("Published image digest differs", result.stderr)
        copies = [line for line in self.oras_log.read_text().splitlines() if line.startswith("cp ")]
        self.assertEqual(len(copies), 1)
        self.assertEqual((self.report / "published-digests.txt").read_text(), "")

    def test_exact_pass_coverage_promotes_archive_digest_to_each_release_tag(self) -> None:
        self.scan()
        self.publish()
        calls = self.oras_log.read_text().splitlines()
        copies = [call for call in calls if call.startswith("cp ")]
        fetches = [call for call in calls if call.startswith("manifest fetch --descriptor ")]
        self.assertEqual(len(copies), 2)
        self.assertTrue(all("--from-oci-layout" in call for call in copies))
        self.assertEqual(len(fetches), 2)
        self.assertEqual(
            (self.report / "published-digests.txt").read_text().splitlines(),
            [
                f"ghcr.io/example/relay:1.2.3 {self.image_digest}",
                f"ghcr.io/example/relay:latest {self.image_digest}",
            ],
        )


if __name__ == "__main__":
    unittest.main()
