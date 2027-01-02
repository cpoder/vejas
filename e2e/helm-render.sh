#!/bin/bash
# The Helm chart without a cluster: it lints, its renders are the kept ones
# (e2e/helm-renders), what is wrong in the values is refused with a sentence
# that says what to write, and its versions are the runtime's.
#   e2e/helm-render.sh            UPDATE=1 writes the renders anew
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
# nothing here asks a cluster, and none could be
export KUBECONFIG=/dev/null
CHART=deploy/helm/vejas
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

echo "── the versions"
runtime=$(sed -n 's/^version = "\(.*\)"$/\1/p' core/Cargo.toml | head -1)
for field in version appVersion; do
  got=$(sed -n "s/^$field: \"\{0,1\}\([^\"]*\)\"\{0,1\}$/\1/p" $CHART/Chart.yaml)
  [ "$got" = "$runtime" ] && ok "$field is core/Cargo.toml's $runtime" ||
    ko "Chart.yaml: $field is $got and core/Cargo.toml says $runtime. Write $runtime"
done

echo "── lint and renders"
# Helm 3 and Helm 4 differ by blank lines between the objects: they are left out
render() { helm template vejas $CHART --namespace default --kube-version 1.30.0 "$@" | sed '/^$/d'; }
for values in e2e/helm-renders/*.values.yaml; do
  name=$(basename "$values" .values.yaml)
  out=$(helm lint $CHART --kube-version 1.30.0 -f "$values" 2>&1) || ko "helm lint, $name: $out"
  if [ "${UPDATE:-}" = 1 ]; then render -f "$values" > "e2e/helm-renders/$name.yaml"; fi
  if diff -u "e2e/helm-renders/$name.yaml" <(render -f "$values"); then
    ok "$name renders as kept"
  else
    ko "$name differs from e2e/helm-renders/$name.yaml (UPDATE=1 writes it anew)"
  fi
done

echo "── refusals"
# refused WORDS SETTINGS...: the render with them fails and says WORDS
refused() {
  local words=$1 out; shift
  if out=$(render -f e2e/helm-renders/one.values.yaml "$@" 2>&1); then
    ko "taken: $*"
  elif matches -F -- "$words" <<< "$out"; then
    ok "refused: $words"
  else
    ko "refused without \"$words\": $out"
  fi
}
refused "bus.servers is empty" --set bus.servers=null
refused "no workspace" --set workspace.flows=
refused "additional properties 'replica' not allowed" --set replica=2
refused "additional properties 'server' not allowed" --set bus.server=x
refused "set bus.copies to 1" --set bus.copies=3
refused "value must be one of 1, 3, 5" --set bus.copies=2
refused "does not match pattern" --set environment=environments/prod
refused "takes no user or password" --set 'bus.servers={nats://u:p@nats:4222}'
refused "takes the place of the ConfigMaps" --set workspace.fromImage=/workspace
refused "needs Vejas 0.11.0 or later" --set image.tag=v0.10.0

echo
[ $fail -eq 0 ] && echo "the chart holds" || echo "FAILED"
exit $fail
