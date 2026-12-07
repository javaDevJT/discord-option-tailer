#!/usr/bin/env bash
set -euo pipefail

die() {
  echo "[container-security] $*" >&2
  exit 2
}

trim() {
  local value=$1
  value=${value#"${value%%[![:space:]]*}"}
  value=${value%"${value##*[![:space:]]}"}
  printf '%s' "$value"
}

sha256_file() {
  python3 - "$1" <<'PY'
import hashlib
import sys

digest = hashlib.sha256()
with open(sys.argv[1], "rb") as image:
    for chunk in iter(lambda: image.read(1024 * 1024), b""):
        digest.update(chunk)
print(digest.hexdigest())
PY
}

# Read the Buildx OCI archive without extracting untrusted paths. The returned
# reference is the descriptor annotation verbatim, so callers do not guess how
# BuildKit encoded the exporter name or tag.
archive_descriptor() {
  python3 - "$1" <<'PY'
import hashlib
import json
import re
import sys
import tarfile

path = sys.argv[1]

def fail(message):
    print(f"Invalid OCI archive: {message}", file=sys.stderr)
    raise SystemExit(1)

def read_member(archive, name):
    try:
        member = archive.getmember(name)
    except KeyError:
        fail(f"missing {name}")
    if not member.isfile():
        fail(f"{name} is not a regular file")
    stream = archive.extractfile(member)
    if stream is None:
        fail(f"cannot read {name}")
    return stream.read()

def read_json(archive, name):
    try:
        return json.loads(read_member(archive, name))
    except (UnicodeDecodeError, json.JSONDecodeError):
        fail(f"invalid JSON in {name}")

def read_blob(archive, digest):
    if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        fail("unsupported or malformed blob digest")
    data = read_member(archive, f"blobs/sha256/{digest[7:]}")
    if hashlib.sha256(data).hexdigest() != digest[7:]:
        fail(f"blob digest mismatch for {digest}")
    return data

def platform_name(descriptor):
    platform = descriptor.get("platform") or {}
    os_name = platform.get("os")
    architecture = platform.get("architecture")
    if os_name == "unknown" and architecture == "unknown":
        annotations = descriptor.get("annotations") or {}
        if annotations.get("vnd.docker.reference.type") == "attestation-manifest":
            return None
    if not os_name or not architecture:
        fail("image manifest has no platform metadata")
    result = f"{os_name}/{architecture}"
    variant = platform.get("variant")
    if variant:
        result += f"/{variant}"
    if not re.fullmatch(r"linux/(?:amd64|arm64)(?:/v[0-9]+)?", result):
        fail(f"unsupported image platform {result}")
    return result

try:
    with tarfile.open(path, "r:*") as archive:
        layout = read_json(archive, "oci-layout")
        if layout.get("imageLayoutVersion") != "1.0.0":
            fail("unsupported OCI layout version")
        index = read_json(archive, "index.json")
        descriptors = index.get("manifests")
        if index.get("schemaVersion") != 2 or not isinstance(descriptors, list) or len(descriptors) != 1:
            fail("expected exactly one named image in the OCI layout")
        descriptor = descriptors[0]
        annotations = descriptor.get("annotations") or {}
        reference = annotations.get("org.opencontainers.image.ref.name")
        if not isinstance(reference, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:@/+,-]*", reference) or "," in reference:
            fail("missing or ambiguous OCI image reference annotation")
        digest = descriptor.get("digest")
        document = read_json(archive, f"blobs/sha256/{digest[7:]}") if isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest) else None
        if document is None:
            fail("missing or malformed image manifest digest")
        raw_document = read_blob(archive, digest)
        if json.loads(raw_document) != document:
            fail("inconsistent image manifest")

        media_type = descriptor.get("mediaType", "")
        platforms = []
        if "image.index" in media_type or "manifest.list" in media_type or isinstance(document.get("manifests"), list):
            child_descriptors = document.get("manifests")
            if not isinstance(child_descriptors, list):
                fail("image index has no manifest list")
            for child in child_descriptors:
                name = platform_name(child)
                if name is not None:
                    platforms.append(name)
        else:
            platform = descriptor.get("platform")
            if not platform:
                config = document.get("config") or {}
                try:
                    config_document = json.loads(read_blob(archive, config.get("digest")))
                except json.JSONDecodeError:
                    fail("invalid image config JSON")
                platform = {
                    "os": config_document.get("os"),
                    "architecture": config_document.get("architecture"),
                    "variant": config_document.get("variant"),
                }
            name = platform_name({"platform": platform})
            if name is not None:
                platforms.append(name)
        if not platforms:
            fail("image has no scannable platforms")
        if len(set(platforms)) != len(platforms):
            fail("image has duplicate platform manifests")
        print(f"{reference}\t{digest}\t{','.join(platforms)}")
except (OSError, tarfile.TarError, KeyError) as error:
    fail(str(error))
PY
}

parsed_platforms=()
validate_platforms() {
  local raw piece platform prior
  local -a pieces=()
  raw=$(trim "${1:-}")
  [[ -n "$raw" ]] || die "SECURITY_PLATFORMS is empty"
  [[ "$raw" != ,* && "$raw" != *, && "$raw" != *,,* ]] || die "SECURITY_PLATFORMS has an empty entry"
  IFS=',' read -r -a pieces <<< "$raw"
  parsed_platforms=()
  for piece in "${pieces[@]}"; do
    platform=$(trim "$piece")
    [[ "$platform" =~ ^linux/(amd64|arm64)(/v[0-9]+)?$ ]] || die "Unsupported or empty image platform: $platform"
    for prior in "${parsed_platforms[@]:-}"; do
      [[ "$prior" != "$platform" ]] || die "Duplicate image platform: $platform"
    done
    parsed_platforms+=("$platform")
  done
  [[ ${#parsed_platforms[@]} -gt 0 ]] || die "SECURITY_PLATFORMS is empty"
}

validate_archive_platforms() {
  local actual_list=$1 platform expected found
  validate_platforms "$actual_list"
  local actual_platforms=("${parsed_platforms[@]}")
  [[ ${#actual_platforms[@]} -eq ${#requested_platforms[@]} ]] || die "OCI archive platform set differs from requested platforms"
  for platform in "${actual_platforms[@]}"; do
    found=false
    for expected in "${requested_platforms[@]}"; do
      [[ "$expected" == "$platform" ]] && found=true
    done
    [[ "$found" == true ]] || die "OCI archive contains an unrequested platform: $platform"
  done
  for platform in "${requested_platforms[@]}"; do
    found=false
    for expected in "${actual_platforms[@]}"; do
      [[ "$expected" == "$platform" ]] && found=true
    done
    [[ "$found" == true ]] || die "OCI archive is missing requested platform: $platform"
  done
}

read_one_line() {
  local file=$1 first extra
  [[ -s "$file" ]] || die "Missing evidence file: $file"
  exec 3< "$file"
  IFS= read -r first <&3 || [[ -n "$first" ]] || { exec 3<&-; die "Invalid evidence file: $file"; }
  [[ -n "$first" ]] || { exec 3<&-; die "Invalid evidence file: $file"; }
  if IFS= read -r extra <&3 || [[ -n "$extra" ]]; then
    exec 3<&-
    die "Expected one line in evidence file: $file"
  fi
  exec 3<&-
  REPLY=$first
}

validate_gate() {
  local line platform prior expected found
  local -a seen=()
  [[ -s "$SECURITY_REPORT_DIRECTORY/gate.txt" ]] || die "Missing successful security gate evidence"
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" == "PASS "* ]] || die "Invalid or failed security gate row"
    platform=${line#PASS }
    [[ "$platform" =~ ^linux/(amd64|arm64)(/v[0-9]+)?$ ]] || die "Invalid platform in security gate"
    for prior in "${seen[@]:-}"; do
      [[ "$prior" != "$platform" ]] || die "Duplicate security gate result for $platform"
    done
    seen+=("$platform")
  done < "$SECURITY_REPORT_DIRECTORY/gate.txt"
  [[ ${#seen[@]} -eq ${#requested_platforms[@]} ]] || die "Security gate coverage is incomplete or contains extra platforms"
  for expected in "${requested_platforms[@]}"; do
    found=false
    for platform in "${seen[@]}"; do
      [[ "$expected" == "$platform" ]] && found=true
    done
    [[ "$found" == true ]] || die "Security gate is missing PASS for $expected"
  done
}

case "${1:-}" in
  prepare)
    : "${SECURITY_REPORT_DIRECTORY:?}" "${SECURITY_PUBLISH:?}" "${GITHUB_OUTPUT:?}"
    mkdir -p "$SECURITY_REPORT_DIRECTORY"
    archive="$SECURITY_REPORT_DIRECTORY.oci.tar"
    repository="container-security-local"
    tags_file="$SECURITY_REPORT_DIRECTORY/release-tags.txt"
    : > "$tags_file"
    if [[ "$SECURITY_PUBLISH" == true ]]; then
      : "${SECURITY_RELEASE_TAGS:?}"
      repository=""
      declare -a seen_tags=()
      while IFS= read -r tag || [[ -n "$tag" ]]; do
        tag=$(trim "$tag")
        [[ -n "$tag" ]] || continue
        [[ "$tag" =~ ^ghcr\.io/[a-zA-Z0-9._/-]+:[a-zA-Z0-9_.-]+$ ]] || die "Unsupported release tag: $tag"
        duplicate=false
        for prior in "${seen_tags[@]:-}"; do
          [[ "$prior" != "$tag" ]] || duplicate=true
        done
        [[ "$duplicate" == false ]] || die "Duplicate release tag: $tag"
        seen_tags+=("$tag")
        candidate="${tag%:*}"
        if [[ -n "$repository" && "$candidate" != "$repository" ]]; then
          die "One build must publish to one image repository"
        fi
        repository=$candidate
        printf '%s\n' "$tag" >> "$tags_file"
      done <<< "$SECURITY_RELEASE_TAGS"
      [[ -s "$tags_file" ]] || die "No release tags were provided"
    elif [[ "$SECURITY_PUBLISH" != false ]]; then
      die "SECURITY_PUBLISH must be true or false"
    fi
    exporter="type=oci,dest=$archive,name=security-scan"
    printf '%s\n' "$repository" > "$SECURITY_REPORT_DIRECTORY/repository.txt"
    sha256_file "$tags_file" > "$SECURITY_REPORT_DIRECTORY/release-tags.sha256"
    printf 'repository=%s\nexporter=%s\narchive=%s\n' "$repository" "$exporter" "$archive" >> "$GITHUB_OUTPUT"
    ;;

  prepare-scan)
    : "${SECURITY_ARCHIVE:?}" "${SECURITY_PLATFORMS:?}" "${SECURITY_REPORT_DIRECTORY:?}" "${GITHUB_OUTPUT:?}"
    archive=$SECURITY_ARCHIVE
    [[ -f "$archive" && ! -L "$archive" ]] || die "OCI archive is missing or is not a regular file"
    mkdir -p "$SECURITY_REPORT_DIRECTORY"
    validate_platforms "$SECURITY_PLATFORMS"
    requested_platforms=("${parsed_platforms[@]}")
    scan_archive="$SECURITY_REPORT_DIRECTORY/scan-snapshot.oci.tar"
    rm -f -- "$scan_archive" "$SECURITY_REPORT_DIRECTORY/gate.txt" \
      "$SECURITY_REPORT_DIRECTORY/commons-gate.txt" \
      "$SECURITY_REPORT_DIRECTORY/scanned-archive.sha256" \
      "$SECURITY_REPORT_DIRECTORY/scanned-image-digest.txt" \
      "$SECURITY_REPORT_DIRECTORY/scanned-oci-reference.txt" \
      "$SECURITY_REPORT_DIRECTORY/requested-platforms.txt" \
      "$SECURITY_REPORT_DIRECTORY/prepared-archive.sha256" \
      "$SECURITY_REPORT_DIRECTORY/prepared-image-digest.txt" \
      "$SECURITY_REPORT_DIRECTORY/prepared-oci-reference.txt" \
      "$SECURITY_REPORT_DIRECTORY/prepared-platforms.txt"
    shopt -s nullglob
    stale_reports=("$SECURITY_REPORT_DIRECTORY"/*.syft.json "$SECURITY_REPORT_DIRECTORY"/*.grype.json)
    if (( ${#stale_reports[@]} )); then
      rm -f -- "${stale_reports[@]}"
    fi

    # Open the source without following symlinks, copy through one file
    # descriptor, and verify that descriptor and path remained stable. The
    # scanner receives only this immutable snapshot.
    snapshot_result=$(python3 - "$archive" "$scan_archive" <<'PY'
import hashlib
import os
import stat
import sys
import tempfile

source_path, snapshot_path = sys.argv[1:]
directory = os.path.dirname(snapshot_path)
source_fd = os.open(source_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
temp_path = None
snapshot_fd = -1

def signature(st):
    return (st.st_dev, st.st_ino, st.st_mode, st.st_nlink, st.st_size, st.st_mtime_ns, st.st_ctime_ns)

def hash_fd(fd):
    os.lseek(fd, 0, os.SEEK_SET)
    digest = hashlib.sha256()
    while True:
        chunk = os.read(fd, 1024 * 1024)
        if not chunk:
            break
        digest.update(chunk)
    return digest.hexdigest()

try:
    before = os.fstat(source_fd)
    if not stat.S_ISREG(before.st_mode):
        raise RuntimeError("OCI archive is not a regular file")
    snapshot_fd, temp_path = tempfile.mkstemp(prefix=".scan-snapshot.", suffix=".oci.tar", dir=directory)
    copied = hashlib.sha256()
    while True:
        chunk = os.read(source_fd, 1024 * 1024)
        if not chunk:
            break
        copied.update(chunk)
        view = memoryview(chunk)
        while view:
            view = view[os.write(snapshot_fd, view):]
    os.fsync(snapshot_fd)
    after = os.fstat(source_fd)
    if signature(before) != signature(after):
        raise RuntimeError("OCI archive changed while creating scan snapshot")
    source_hash = hash_fd(source_fd)
    snapshot_hash = copied.hexdigest()
    if source_hash != snapshot_hash:
        raise RuntimeError("OCI archive changed while creating scan snapshot")
    path_stat = os.stat(source_path, follow_symlinks=False)
    if signature(path_stat) != signature(after):
        raise RuntimeError("OCI archive path changed while creating scan snapshot")
    os.fchmod(snapshot_fd, 0o400)
    os.close(snapshot_fd)
    snapshot_fd = -1
    os.replace(temp_path, snapshot_path)
    temp_path = None
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    final_fd = os.open(snapshot_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        final_stat = os.fstat(final_fd)
        if not stat.S_ISREG(final_stat.st_mode) or final_stat.st_mode & 0o222:
            raise RuntimeError("Scan snapshot is not a read-only regular file")
        if hash_fd(final_fd) != snapshot_hash:
            raise RuntimeError("Scan snapshot checksum verification failed")
    finally:
        os.close(final_fd)
    print(f"{snapshot_path}\t{snapshot_hash}")
finally:
    if snapshot_fd >= 0:
        os.close(snapshot_fd)
    if temp_path is not None:
        try:
            os.unlink(temp_path)
        except FileNotFoundError:
            pass
    os.close(source_fd)
PY
) || die "Unable to create a checksum-verified OCI scan snapshot"
    IFS=$'\t' read -r snapshot_path snapshot_sha <<< "$snapshot_result"
    [[ "$snapshot_path" == "$scan_archive" && "$snapshot_sha" =~ ^[a-f0-9]{64}$ ]] || die "Invalid OCI scan snapshot metadata"
    metadata=$(archive_descriptor "$scan_archive") || die "Unable to read OCI scan snapshot descriptor"
    IFS=$'\t' read -r oci_reference image_digest archive_platforms <<< "$metadata"
    [[ -n "$oci_reference" && "$image_digest" =~ ^sha256:[a-f0-9]{64}$ ]] || die "Invalid OCI archive descriptor"
    validate_archive_platforms "$archive_platforms"
    [[ "$(sha256_file "$archive")" == "$snapshot_sha" && "$(sha256_file "$scan_archive")" == "$snapshot_sha" ]] || die "OCI archive changed while preparing scan snapshot"

    printf '%s\n' "$snapshot_sha" > "$SECURITY_REPORT_DIRECTORY/prepared-archive.sha256"
    printf '%s\n' "$image_digest" > "$SECURITY_REPORT_DIRECTORY/prepared-image-digest.txt"
    printf '%s\n' "$oci_reference" > "$SECURITY_REPORT_DIRECTORY/prepared-oci-reference.txt"
    printf '%s\n' "${requested_platforms[@]}" > "$SECURITY_REPORT_DIRECTORY/prepared-platforms.txt"
    chmod 400 \
      "$SECURITY_REPORT_DIRECTORY/prepared-archive.sha256" \
      "$SECURITY_REPORT_DIRECTORY/prepared-image-digest.txt" \
      "$SECURITY_REPORT_DIRECTORY/prepared-oci-reference.txt" \
      "$SECURITY_REPORT_DIRECTORY/prepared-platforms.txt"
    printf 'snapshot=%s\n' "$scan_archive" >> "$GITHUB_OUTPUT"
    ;;

  seal)
    : "${SECURITY_ARCHIVE:?}" "${SECURITY_SCAN_SNAPSHOT:?}" "${SECURITY_PLATFORMS:?}" "${SECURITY_REPORT_DIRECTORY:?}"
    archive=$SECURITY_ARCHIVE
    scan_archive=$SECURITY_SCAN_SNAPSHOT
    trap 'rm -f -- "$scan_archive"' EXIT
    [[ -f "$archive" && ! -L "$archive" ]] || die "OCI archive is missing or is not a regular file"
    [[ -f "$scan_archive" && ! -L "$scan_archive" ]] || die "OCI scan snapshot is missing or is not a regular file"
    validate_platforms "$SECURITY_PLATFORMS"
    requested_platforms=("${parsed_platforms[@]}")

    read_one_line "$SECURITY_REPORT_DIRECTORY/prepared-archive.sha256"
    prepared_sha=$REPLY
    [[ "$prepared_sha" =~ ^[a-f0-9]{64}$ ]] || die "Invalid prepared archive checksum"
    if [[ "$(sha256_file "$archive")" != "$prepared_sha" || "$(sha256_file "$scan_archive")" != "$prepared_sha" ]]; then
      if [[ -f "$SECURITY_REPORT_DIRECTORY/gate.txt" && ! -L "$SECURITY_REPORT_DIRECTORY/gate.txt" ]]; then
        mv -- "$SECURITY_REPORT_DIRECTORY/gate.txt" "$SECURITY_REPORT_DIRECTORY/commons-gate.txt"
      fi
      printf 'FAIL archive-integrity\n' > "$SECURITY_REPORT_DIRECTORY/gate.txt"
      die "OCI archive or scan snapshot changed during security scanning"
    fi
    read_one_line "$SECURITY_REPORT_DIRECTORY/prepared-image-digest.txt"
    prepared_image_digest=$REPLY
    [[ "$prepared_image_digest" =~ ^sha256:[a-f0-9]{64}$ ]] || die "Invalid prepared image digest"
    read_one_line "$SECURITY_REPORT_DIRECTORY/prepared-oci-reference.txt"
    prepared_oci_reference=$REPLY
    prepared_platforms=()
    while IFS= read -r platform || [[ -n "$platform" ]]; do
      [[ "$platform" =~ ^linux/(amd64|arm64)(/v[0-9]+)?$ ]] || die "Invalid prepared platform"
      prepared_platforms+=("$platform")
    done < "$SECURITY_REPORT_DIRECTORY/prepared-platforms.txt"
    [[ ${#prepared_platforms[@]} -eq ${#requested_platforms[@]} ]] || die "Scan evidence belongs to a different platform request"
    for index in "${!requested_platforms[@]}"; do
      [[ "${prepared_platforms[$index]}" == "${requested_platforms[$index]}" ]] || die "Scan evidence belongs to a different platform request"
    done

    metadata=$(archive_descriptor "$scan_archive") || die "Unable to recheck OCI scan snapshot descriptor"
    IFS=$'\t' read -r oci_reference image_digest archive_platforms <<< "$metadata"
    [[ "$oci_reference" == "$prepared_oci_reference" && "$image_digest" == "$prepared_image_digest" ]] || die "OCI snapshot descriptor differs from prepared evidence"
    validate_archive_platforms "$archive_platforms"
    if [[ "$(sha256_file "$archive")" != "$prepared_sha" || "$(sha256_file "$scan_archive")" != "$prepared_sha" ]]; then
      if [[ -f "$SECURITY_REPORT_DIRECTORY/gate.txt" && ! -L "$SECURITY_REPORT_DIRECTORY/gate.txt" ]]; then
        mv -- "$SECURITY_REPORT_DIRECTORY/gate.txt" "$SECURITY_REPORT_DIRECTORY/commons-gate.txt"
      fi
      printf 'FAIL archive-integrity\n' > "$SECURITY_REPORT_DIRECTORY/gate.txt"
      die "OCI archive or scan snapshot changed before scan evidence was sealed"
    fi

    common_gate="$SECURITY_REPORT_DIRECTORY/gate.txt"
    [[ -f "$common_gate" && ! -L "$common_gate" ]] || die "Missing Commons security gate evidence"
    commons_gate="$SECURITY_REPORT_DIRECTORY/commons-gate.txt"
    [[ ! -e "$commons_gate" && ! -L "$commons_gate" ]] || die "Unexpected existing Commons security gate evidence"
    mv -- "$common_gate" "$commons_gate"
    common_rows=()
    common_statuses=()
    while IFS= read -r line || [[ -n "$line" ]]; do
      [[ "$line" =~ ^(linux/(amd64|arm64)(/v[0-9]+)?)\ (PASS|FAIL)$ ]] || die "Invalid Commons security gate row"
      common_rows+=("$line")
      common_statuses+=("${BASH_REMATCH[4]}")
    done < "$commons_gate"
    [[ ${#common_rows[@]} -eq ${#requested_platforms[@]} ]] || die "Commons security gate coverage is incomplete or has extra platforms"
    for index in "${!requested_platforms[@]}"; do
      [[ "${common_rows[$index]}" == "${requested_platforms[$index]} ${common_statuses[$index]}" ]] || die "Commons security gate platform order differs from the request"
      suffix="${requested_platforms[$index]//\//-}"
      [[ -s "$SECURITY_REPORT_DIRECTORY/$suffix.syft.json" && -s "$SECURITY_REPORT_DIRECTORY/$suffix.grype.json" ]] || die "Commons scan reports are incomplete for ${requested_platforms[$index]}"
    done
    failed=false
    for status in "${common_statuses[@]}"; do
      [[ "$status" == PASS ]] || failed=true
    done
    if [[ "$failed" == true ]]; then
      : > "$SECURITY_REPORT_DIRECTORY/gate.txt.tmp"
      for index in "${!requested_platforms[@]}"; do
        printf '%s %s\n' "${common_statuses[$index]}" "${requested_platforms[$index]}" >> "$SECURITY_REPORT_DIRECTORY/gate.txt.tmp"
      done
      mv -- "$SECURITY_REPORT_DIRECTORY/gate.txt.tmp" "$SECURITY_REPORT_DIRECTORY/gate.txt"
      die "Commons High/Critical security gate failed"
    fi

    gate_tmp="$SECURITY_REPORT_DIRECTORY/gate.txt.tmp"
    : > "$gate_tmp"
    for platform in "${requested_platforms[@]}"; do
      printf 'PASS %s\n' "$platform" >> "$gate_tmp"
    done
    printf '%s\n' "${requested_platforms[@]}" > "$SECURITY_REPORT_DIRECTORY/requested-platforms.txt.tmp"
    printf '%s\n' "$prepared_sha" > "$SECURITY_REPORT_DIRECTORY/scanned-archive.sha256.tmp"
    printf '%s\n' "$prepared_image_digest" > "$SECURITY_REPORT_DIRECTORY/scanned-image-digest.txt.tmp"
    printf '%s\n' "$prepared_oci_reference" > "$SECURITY_REPORT_DIRECTORY/scanned-oci-reference.txt.tmp"
    mv -- "$gate_tmp" "$SECURITY_REPORT_DIRECTORY/gate.txt"
    mv -- "$SECURITY_REPORT_DIRECTORY/requested-platforms.txt.tmp" "$SECURITY_REPORT_DIRECTORY/requested-platforms.txt"
    mv -- "$SECURITY_REPORT_DIRECTORY/scanned-archive.sha256.tmp" "$SECURITY_REPORT_DIRECTORY/scanned-archive.sha256"
    mv -- "$SECURITY_REPORT_DIRECTORY/scanned-image-digest.txt.tmp" "$SECURITY_REPORT_DIRECTORY/scanned-image-digest.txt"
    mv -- "$SECURITY_REPORT_DIRECTORY/scanned-oci-reference.txt.tmp" "$SECURITY_REPORT_DIRECTORY/scanned-oci-reference.txt"
    ;;

  publish)
    : "${SECURITY_ARCHIVE:?}" "${SECURITY_PLATFORMS:?}" "${SECURITY_REPORT_DIRECTORY:?}" "${ORAS_CMD:?}"
    archive=$SECURITY_ARCHIVE
    [[ -f "$archive" && ! -L "$archive" ]] || die "OCI archive is missing or is not a regular file"
    validate_platforms "$SECURITY_PLATFORMS"
    requested_platforms=("${parsed_platforms[@]}")
    validate_gate

    requested_file="$SECURITY_REPORT_DIRECTORY/requested-platforms.txt"
    [[ -s "$requested_file" ]] || die "Missing requested-platform evidence"
    stored_platforms=()
    while IFS= read -r platform || [[ -n "$platform" ]]; do
      [[ "$platform" =~ ^linux/(amd64|arm64)(/v[0-9]+)?$ ]] || die "Invalid requested-platform evidence"
      stored_platforms+=("$platform")
    done < "$requested_file"
    [[ ${#stored_platforms[@]} -eq ${#requested_platforms[@]} ]] || die "Gate evidence belongs to a different platform request"
    for index in "${!requested_platforms[@]}"; do
      [[ "${stored_platforms[$index]}" == "${requested_platforms[$index]}" ]] || die "Gate evidence belongs to a different platform request"
    done
    read_one_line "$SECURITY_REPORT_DIRECTORY/scanned-archive.sha256"
    scanned_archive_sha=$REPLY
    [[ "$scanned_archive_sha" =~ ^[a-f0-9]{64}$ ]] || die "Invalid scanned archive digest"
    read_one_line "$SECURITY_REPORT_DIRECTORY/scanned-image-digest.txt"
    scanned_image_digest=$REPLY
    [[ "$scanned_image_digest" =~ ^sha256:[a-f0-9]{64}$ ]] || die "Invalid scanned image digest"
    read_one_line "$SECURITY_REPORT_DIRECTORY/scanned-oci-reference.txt"
    scanned_oci_reference=$REPLY
    [[ "$(sha256_file "$archive")" == "$scanned_archive_sha" ]] || die "OCI archive changed after security scanning"

    tags_file="$SECURITY_REPORT_DIRECTORY/release-tags.txt"
    read_one_line "$SECURITY_REPORT_DIRECTORY/release-tags.sha256"
    tags_sha=$REPLY
    [[ "$tags_sha" =~ ^[a-f0-9]{64}$ && "$(sha256_file "$tags_file")" == "$tags_sha" ]] || die "Release tag evidence changed after preparation"
    read_one_line "$SECURITY_REPORT_DIRECTORY/repository.txt"
    prepared_repository=$REPLY
    release_tags=()
    repository=""
    while IFS= read -r tag || [[ -n "$tag" ]]; do
      [[ "$tag" =~ ^ghcr\.io/[a-zA-Z0-9._/-]+:[a-zA-Z0-9_.-]+$ ]] || die "Invalid prepared release tag"
      candidate="${tag%:*}"
      if [[ -n "$repository" && "$candidate" != "$repository" ]]; then
        die "Prepared release tags span multiple repositories"
      fi
      for prior in "${release_tags[@]:-}"; do
        [[ "$prior" != "$tag" ]] || die "Duplicate prepared release tag"
      done
      repository=$candidate
      release_tags+=("$tag")
    done < "$tags_file"
    [[ ${#release_tags[@]} -gt 0 && "$repository" == "$prepared_repository" ]] || die "No valid prepared release tags"
    command -v "$ORAS_CMD" >/dev/null 2>&1 || die "ORAS command is unavailable"

    umask 077
    publish_archive="${archive%.tar}.publish.$$.oci.tar"
    trap 'rm -f "$publish_archive"' EXIT
    cp -- "$archive" "$publish_archive"
    chmod 400 "$publish_archive"
    [[ "$(sha256_file "$publish_archive")" == "$scanned_archive_sha" && "$(sha256_file "$archive")" == "$scanned_archive_sha" ]] || die "OCI archive changed while creating publication snapshot"
    metadata=$(archive_descriptor "$publish_archive") || die "Unable to read OCI archive descriptor"
    IFS=$'\t' read -r oci_reference image_digest archive_platforms <<< "$metadata"
    [[ "$oci_reference" == "$scanned_oci_reference" && "$image_digest" == "$scanned_image_digest" ]] || die "OCI archive descriptor differs from scanned evidence"
    validate_archive_platforms "$archive_platforms"
    : > "$SECURITY_REPORT_DIRECTORY/published-digests.txt"
    for tag in "${release_tags[@]}"; do
      [[ "$(sha256_file "$publish_archive")" == "$scanned_archive_sha" && "$(sha256_file "$archive")" == "$scanned_archive_sha" ]] || die "OCI archive changed before publication"
      # Suppress registry-client diagnostics because implementations may echo
      # auth metadata on failures. The local action reports only the safe target.
      if ! "$ORAS_CMD" cp --from-oci-layout "$publish_archive:$oci_reference" "$tag" >/dev/null 2>&1; then
        die "ORAS failed to publish $tag"
      fi
      if ! remote_descriptor=$("$ORAS_CMD" manifest fetch --descriptor "$tag" 2>/dev/null); then
        die "Unable to verify published digest for $tag"
      fi
      if ! remote_digest=$(printf '%s' "$remote_descriptor" | python3 -c 'import json,sys; print(json.load(sys.stdin)["digest"])' 2>/dev/null); then
        die "Unable to parse published digest for $tag"
      fi
      [[ "$remote_digest" == "$scanned_image_digest" ]] || die "Published image digest differs from scanned OCI manifest for $tag"
      printf '%s %s\n' "$tag" "$remote_digest" >> "$SECURITY_REPORT_DIRECTORY/published-digests.txt"
    done
    [[ "$(sha256_file "$publish_archive")" == "$scanned_archive_sha" && "$(sha256_file "$archive")" == "$scanned_archive_sha" ]] || die "OCI archive changed during publication"
    ;;

  *) echo "Usage: $0 prepare|prepare-scan|seal|publish" >&2; exit 2 ;;
esac
