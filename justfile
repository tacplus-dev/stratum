# Local development builds, and `just gates`: the checks the looper and the
# nightly scanner run before and after every change to main.

TACPLUS := env_var_or_default("TACPLUS_BIN", "tacplus")
TRIVY := env_var_or_default("TRIVY_BIN", "trivy")

default: generate

# Regenerate model/target/generated-sources (not committed) with exactly the
# release tacplus.lock pins (moved only by `tacplus pin`, in a commit: #32), in
# the build image it names; any other compiler is refused, so a new patch never
# reaches main without a commit. Generated code is never committed or edited by
# hand, so generation must leave every tracked file as it found it.
generate:
  #!/usr/bin/env bash
  set -euo pipefail
  # The pin is an exact release (X.Y.Z) or main at a commit (`tacplus: main`,
  # `commit: <40 hex>`; the release cycle's rule 5), which the build image's
  # tacplus builds from source and stamps main-<12 hex> (tacplus images/tacplus.sh).
  pin="$(sed -n -E 's/^tacplus:[[:space:]]*"?([0-9]+\.[0-9]+\.[0-9]+|main)"?[[:space:]]*$/\1/p' tacplus.lock)"
  [[ -n "$pin" ]] || { echo "generate: tacplus.lock pins no tacplus release (X.Y.Z, or main with commit:)" >&2; exit 1; }
  if [[ "$pin" == main ]]; then
    commit="$(sed -n -E 's/^commit:[[:space:]]*"?([0-9a-f]{40})"?[[:space:]]*$/\1/p' tacplus.lock)"
    [[ -n "$commit" ]] || { echo "generate: tacplus.lock pins main without commit: <40 hex>" >&2; exit 1; }
    pin="main-${commit:0:12}"
  fi
  running="$({{TACPLUS}} --version | awk '{print $NF}')"
  if [[ "$running" != "$pin" ]]; then
    echo "generate: tacplus.lock pins tacplus $pin, but {{TACPLUS}} is $running" >&2; exit 1
  fi
  before="$(git diff HEAD | sha256sum)"
  {{TACPLUS}} build --tag latest
  if [[ "$(git diff HEAD | sha256sum)" != "$before" ]]; then
    echo "generate: tacplus build changed tracked files:" >&2; git status --short >&2; exit 1
  fi

# Nothing under a build output may be tracked.
check-generated: generate
  #!/usr/bin/env bash
  set -euo pipefail
  if [[ -n "$(git ls-files model/target codegen/target server/target target)" ]]; then
    echo "check-generated: target/ is build output and must not be committed" >&2; exit 1
  fi

# model's antrun step skips tacplus when the generated sources exist, so this
# compiles exactly what generate just wrote.
build: generate
  mvn -B -q install -DskipTests

test: build
  mvn -B test

# Advisories in the release jar itself, shaded copies included: a library
# another jar relocates into its own packages (jackson inside Hazelcast, #28) is
# no dependency, so no check of the resolved tree sees it. HIGH and above fail,
# except those .trivyignore.yaml accepts, each until its expiry. For local use:
# the build's security job scans the same jar on every land, under
# security-exceptions.yaml (tacplus-dev/looper#147), so it is not in `gates`,
# which run in the build image, without trivy (#36).
audit-jar: build
  {{TRIVY}} rootfs --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --ignorefile .trivyignore.yaml server/target/stratum.jar

# The release scripts (.github/workflows/release.yml), on a fixture repository.
test-release:
  ci/release_test.sh

# The gates every change passes before it is pushed.
gates: check-generated test test-release

clean:
  rm -rf model/target codegen/target server/target target
