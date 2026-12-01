#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
version="1.12.0"
modules=(api common bundled-guava core aws aliyun orc parquet arrow data)
lock="$root/.pangrova/scripts/iceberg-release.sha512"
repository="${MAVEN_REPO_LOCAL:-$HOME/.m2/repository}"
mode="${1:-resolve}"
if [[ "$mode" == --check-only ]]; then
  [[ $# -le 2 ]] || exit 2
  repository="${2:-$repository}"
elif [[ "$mode" != resolve || $# -gt 1 ]]; then
  echo "Usage: $0 [resolve | --check-only [maven-repository]]" >&2
  exit 2
fi

project_version="$(sed -nE 's/.*<iceberg.version>([^<]+)<\/iceberg.version>.*/\1/p' "$root/pom.xml")"
if [[ "$project_version" != "$version" ]]; then
  echo "Iceberg Maven release and published checksum lock differ" >&2
  exit 1
fi
# The lock is only publisher-provided Maven Central checksums for the official
# release. Require exactly each JAR/POM, not an incomplete or extra artifact set.
expected_paths() {
  local module extension
  for module in "${modules[@]}"; do
    for extension in jar pom; do
      printf 'org/apache/iceberg/iceberg-%s/%s/iceberg-%s-%s.%s\n' \
        "$module" "$version" "$module" "$version" "$extension"
    done
  done
}
if ! diff -u <(expected_paths | sort) <(awk '{print $2}' "$lock" | sort); then
  echo "Iceberg release checksum lock does not cover the exact module cohort" >&2
  exit 1
fi

if [[ "$mode" == resolve ]]; then
  cd "$root"
  # Standard Maven resolution only: no source checkout, Gradle, local builds,
  # custom repository, or install-file. CI supplies the canonical Maven mirror.
  for module in "${modules[@]}"; do
    coordinate="org.apache.iceberg:iceberg-$module:$version"
    mvn -N -B -C -ntp "-Dmaven.repo.local=$repository" \
      org.apache.maven.plugins:maven-dependency-plugin:3.7.0:get \
      "-Dartifact=$coordinate:jar" -Dtransitive=false
    pom="$repository/org/apache/iceberg/iceberg-$module/$version/iceberg-$module-$version.pom"
    if [[ ! -f "$pom" ]]; then
      mvn -N -B -C -ntp "-Dmaven.repo.local=$repository" \
        org.apache.maven.plugins:maven-dependency-plugin:3.7.0:get \
        "-Dartifact=$coordinate:pom" -Dtransitive=false
    fi
  done
fi
(cd "$repository" && sha512sum --check --strict "$lock")
echo "Verified official Apache Iceberg $version Maven release"
