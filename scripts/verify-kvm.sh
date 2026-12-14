#!/usr/bin/env bash
# Use a fresh data root and never operate on a running daemon's volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -r /dev/kvm && -w /dev/kvm ]] || { echo "Requires read/write access to /dev/kvm" >&2; exit 1; }
: "${CUBIKIN_KERNEL:?set path to guest kernel}"
: "${CUBIKIN_VMM:?set path to Cloud Hypervisor}"
: "${CUBIKIN_KVM_ROOT:?set path to source data root}"
export CUBIKIN_KERNEL="$(realpath "$CUBIKIN_KERNEL")"
export CUBIKIN_VMM="$(realpath "$CUBIKIN_VMM")"
template="$(realpath "$CUBIKIN_KVM_ROOT/templates/busybox.img")"
[[ -r "$template" && -x "$CUBIKIN_VMM" && -r "$CUBIKIN_KERNEL" ]]
command -v debugfs >/dev/null
output=$(mktemp -d "$PWD/kvm-results-XXXXXXXX")
echo "Results in $output"
work=$(mktemp -d "$PWD/.kvm-run-XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
export CUBIKIN_KVM_ROOT="$work/data" CUBIKIN_BIN_DIR="$work/bin"
mkdir -p "$CUBIKIN_KVM_ROOT/templates" "$CUBIKIN_BIN_DIR"
cp --reflink=never -- "$template" "$CUBIKIN_KVM_ROOT/templates/busybox.img"
{
  uname -srmo
  "$CUBIKIN_VMM" --version
  go version
  sha256sum "$template" "$CUBIKIN_KERNEL"
  df -T "$work"
  lscpu
} >"$output/host.txt"
CGO_ENABLED=0 go build -o "$CUBIKIN_BIN_DIR/" ./cmd/cubikind ./cmd/cubikin
CGO_ENABLED=0 go test -c -o "$work/check" ./internal/cloudhypervisor
"$work/check" -test.v -test.run '^TestCloud(ExecuteIntegration|SnapshotResumeRetry)$' -test.timeout 6m |& tee "$output/lifecycle.log"
python3 tests/e2e/daemon.py |& tee "$output/daemon.log"
export CUBIKIN_COMPARE_CSV="$output/comparison.csv"
"$work/check" -test.v -test.run '^TestCompareStartup$' -test.timeout 12m |& tee "$output/comparison.log"
python3 scripts/compare-startup.py "$CUBIKIN_COMPARE_CSV" | tee "$output/comparison.txt"
"$work/check" -test.v -test.run '^TestCloudQueuedRefill$' -test.timeout 3m |& tee "$output/queue.log"
export CUBIKIN_BURST_CSV="$output/burst.csv"
"$work/check" -test.v -test.run '^TestDeliveryBurst$' -test.timeout 35m |& tee "$output/burst.log"
python3 scripts/report-burst.py "$CUBIKIN_BURST_CSV" | tee "$output/burst.txt"
if [[ "${CUBIKIN_CONTROLLER_KVM:-}" == 1 ]]; then
  scripts/test-controller.sh |& tee "$output/controller.log"
fi
for directory in volumes snapshots; do
  [[ -z "$(find "$CUBIKIN_KVM_ROOT/$directory" -mindepth 1 -print -quit)" ]] || { echo "leaked $directory" >&2; exit 1; }
done
