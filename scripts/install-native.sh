#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
[[ $(uname -m) == x86_64 ]] || { echo "The pinned binaries target Linux x86_64." >&2; exit 1; }
mkdir -p -- "$install_root"
exec 9>"$install_root/.install.lock"
flock 9
staging=$(mktemp -d "$install_root/.install.XXXXXXXX")
trap 'rm -rf -- "$staging"' EXIT

install_archive() {
  local directory=$1 url=$2 bits=$3 checksum_url=$4 archive expected actual
  if [[ -f "$install_root/$directory/.expense-pipeline-verified" ]]; then
    printf 'Already verified %s\n' "$directory"
    return
  fi
  [[ ! -e "$install_root/$directory" ]] || {
    printf 'Existing installation lacks a verification receipt: %s\n' "$install_root/$directory" >&2
    return 1
  }
  archive="$staging/${url##*/}"
  curl --fail --silent --show-error --location --retry 2 -o "$archive.sha" "$checksum_url"
  expected=$(python3 - "$bits" "$archive.sha" "${archive##*/}" <<'PY'
import re
import sys
from pathlib import Path

bits, path, filename = sys.argv[1:]
value = Path(path).read_text().replace(filename, "")
digits = int(bits) // 4
matches = set(re.findall(rf"(?<![0-9a-fA-F])[0-9a-fA-F]{{{digits}}}(?![0-9a-fA-F])", value))
if not matches:
    # Some Apache checksums separate hexadecimal groups with spaces.
    compact = "".join(value.split()).strip(":")
    if re.fullmatch(rf"[0-9a-fA-F]{{{digits}}}", compact):
        matches.add(compact)
if len(matches) != 1:
    raise SystemExit("Expected exactly one published SHA digest")
print(matches.pop().lower())
PY
  )
  printf 'Downloading %s\n' "${archive##*/}"
  curl --fail --silent --show-error --location --retry 2 -o "$archive" "$url"
  actual=$("sha${bits}sum" -- "$archive")
  [[ "${actual%% *}" == "$expected" ]] || { printf 'Checksum mismatch for %s\n' "$url" >&2; return 1; }
  mkdir -- "$staging/$directory"
  tar -xzf "$archive" --no-same-owner --strip-components=1 -C "$staging/$directory"
  printf 'SHA%s %s %s\n' "$bits" "$expected" "$url" >"$staging/$directory/.expense-pipeline-verified"
  mv -T -- "$staging/$directory" "$install_root/$directory"
  printf 'Verified and installed %s (SHA%s)\n' "$directory" "$bits"
}

kafka_url=https://archive.apache.org/dist/kafka/4.2.2/kafka_2.13-4.2.2.tgz
spark_url=https://downloads.apache.org/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz
cassandra_url=https://downloads.apache.org/cassandra/5.0.9/apache-cassandra-5.0.9-bin.tar.gz
temurin_url=https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jdk_x64_linux_hotspot_17.0.21.1_2.tar.gz

install_archive "${kafka##*/}" "$kafka_url" 512 "$kafka_url.sha512"
install_archive "${spark##*/}" "$spark_url" 512 "$spark_url.sha512"
install_archive "${cassandra##*/}" "$cassandra_url" 512 "$cassandra_url.sha512"
install_archive "${java17##*/}" "$temurin_url" 256 "$temurin_url.sha256.txt"
