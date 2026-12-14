#!/usr/bin/env bash
# Run the real Kubernetes API server and etcd locally, without a kubeconfig.
set -euo pipefail
cd "$(dirname "$0")/../controller"
if [[ -z "${KUBEBUILDER_ASSETS:-}" ]]; then
  [[ "$(uname -sm)" == "Linux x86_64" ]] || { echo "Set KUBEBUILDER_ASSETS for this platform" >&2; exit 1; }
  cache="${XDG_CACHE_HOME:-$HOME/.cache}/cubikin/envtest-1.32.0"
  mkdir -p "$cache"
  archive="$cache/envtest-v1.32.0-linux-amd64.tar.gz"
  if [[ ! -f "$archive" ]]; then
    curl --fail --location --retry 3 -o "$archive.tmp" "https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v1.32.0/${archive##*/}"
    mv "$archive.tmp" "$archive"
  fi
  sha=3a9584af30d041c42893d8f7a860aa434976d4aee479cf2e9a50a9e5677dcc83d3012a2146a6feb5b2e95a7b3c6f657ae9c591745981262da8b06e4b61dcdf17
  echo "$sha  $archive" | sha512sum -c -
  tar -xzf "$archive" -C "$cache"
  export KUBEBUILDER_ASSETS="$cache/controller-tools/envtest"
fi
for exe in kube-apiserver etcd; do
  [[ -x "$KUBEBUILDER_ASSETS/$exe" ]] || { echo "$exe unavailable" >&2; exit 1; }
done
# Hosts without a C compiler can run the race-enabled test built on an
# ABI-compatible Linux workstation. Build and vet the same sources there.
if [[ -n "${CUBIKIN_CONTROLLER_TEST:-}" ]]; then
  exec "$CUBIKIN_CONTROLLER_TEST" -test.run '^TestControlPlane$' -test.v -test.timeout 10m
fi
go test -race -count=1 -v ./...
go vet ./...
