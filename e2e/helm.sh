#!/bin/bash
# docs/book/src/guides/kubernetes.md, played in a kind cluster of its own, made
# and deleted here: the blocks of the guide as they are printed, then what the
# guide says of them. One instance; three on three nodes under a numbered load,
# with a Vejas pod killed, a NATS server killed and an upgrade of the files and
# of the image; a value changed in the panel that outlives its pod.
#   docker build -t vejas:ci . && VEJAS_IMAGE=vejas:ci e2e/helm.sh
# It needs Docker, kind, kubectl, helm, curl and openssl. KIND names the kind
# program, PORT_HTTP and PORT_INGEST the two local ports. It never reads the
# kubeconfig of who runs it: every kubectl and helm gets the one it made.
set -uo pipefail
cd "$(dirname "$0")/.."
REPO=$PWD
. e2e/lib.sh
GUIDE=$REPO/docs/book/src/guides/kubernetes.md
export IMAGE="${VEJAS_IMAGE:-vejas:ci}"
PORT_HTTP="${PORT_HTTP:-8686}" PORT_INGEST="${PORT_INGEST:-8787}"
ports_free "$PORT_HTTP" "$PORT_INGEST" || exit 1
for tool in docker curl openssl "${KIND:-kind}" kubectl helm; do
  command -v "$tool" >/dev/null || { echo "$tool is not there" >&2; exit 1; }
done

T=$(mktemp -d)
export CLUSTER="vejas-helm-$$" KUBECONFIG="$T/kubeconfig" HELM_CONFIG_HOME="$T/helm/config" \
  HELM_CACHE_HOME="$T/helm/cache" HELM_DATA_HOME="$T/helm/data"
export CONTEXT="kind-$CLUSTER" KIND_BIN REAL_KUBECTL REAL_HELM REAL_DOCKER
KIND_BIN=$(command -v "${KIND:-kind}") REAL_KUBECTL=$(command -v kubectl) REAL_HELM=$(command -v helm) REAL_DOCKER=$(command -v docker)
NEXT="vejas-helm-next:$$"
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
# is WANT GOT WHAT
is() { [ "$2" = "$1" ] && ok "$3 ($2)" || ko "$3: $2, not $1"; }
stop_here() { ko "$1"; exit 1; }
say() { echo "── $1 (+${SECONDS}s)"; }

# what the guide's blocks call by name: kubectl and helm on this cluster and no
# other, and docker, whose push goes to the cluster's nodes
mkdir -p "$T/bin" "$T/work"
cat > "$T/bin/kubectl" <<'SH'
#!/bin/bash
[ -n "${KUBECONFIG:-}" ] && [ -n "${CONTEXT:-}" ] || { echo "no kubeconfig or no context" >&2; exit 1; }
exec "$REAL_KUBECTL" --kubeconfig "$KUBECONFIG" --context "$CONTEXT" "$@"
SH
cat > "$T/bin/helm" <<'SH'
#!/bin/bash
[ -n "${KUBECONFIG:-}" ] && [ -n "${CONTEXT:-}" ] || { echo "no kubeconfig or no context" >&2; exit 1; }
# until the guide's values name an image, the chart gets this run's
image=()
case " $* " in
  *" deploy/helm/vejas "*)
    grep -q '^image:' values.yaml ||
      image=(--set "image.repository=${RUN_IMAGE%:*}" --set-string "image.tag=${RUN_IMAGE##*:}") ;;
esac
exec "$REAL_HELM" --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" "$@" ${image[@]+"${image[@]}"}
SH
cat > "$T/bin/docker" <<'SH'
#!/bin/bash
[ "${1:-}" = push ] && exec "$KIND_BIN" load docker-image "$2" --name "$CLUSTER"
exec "$REAL_DOCKER" "$@"
SH
chmod +x "$T"/bin/*
export PATH="$T/bin:$PATH" RUN_IMAGE="$IMAGE"

PF=""
forwarded_no_more() { [ -n "$PF" ] && kill "$PF" 2>/dev/null; wait "$PF" 2>/dev/null; PF=""; }
finish() {
  if [ $fail -ne 0 ]; then
    { kubectl get pods -o wide; kubectl logs deployment/vejas --tail 20; } >&2 2>&1
  fi
  forwarded_no_more
  "$KIND_BIN" delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" >/dev/null 2>&1
  "$REAL_DOCKER" image rm "$NEXT" registry.example.com/shop:1 >/dev/null 2>&1
  rm -rf "$T"
}
trap finish EXIT
trap 'exit 1' INT TERM

# printed WORDS: the first block of the guide that holds WORDS, as printed, with
# this run's image and ports in the place of the guide's
printed() {
  local block
  block=$(awk -v words="$1" '
    /^```/ {
      if (inside) { inside = 0; if (index(block, words)) { printf "%s", block; exit } }
      else { inside = 1; block = "" }
      next
    }
    inside { block = block $0 "\n" }' "$GUIDE")
  [ -n "$block" ] || { echo "the guide has no block with: $1" >&2; return 1; }
  sed "s#ghcr.io/cpoder/vejas-runtime:v0.11.0#$IMAGE#g; s#localhost:8686#localhost:$PORT_HTTP#g;
       s#localhost:8787#localhost:$PORT_INGEST#g; s#8686 8787 >#$PORT_HTTP:8686 $PORT_INGEST:8787 >#g" <<<"$block"
}
# play WORDS: that block, typed in the work folder
play() {
  local block
  block=$(printed "$1") || stop_here "no block"
  (cd "$T/work" && bash -ec "$block") > "$T/out" 2>&1 ||
    { tail -15 "$T/out" >&2; stop_here "the block with \"$1\" failed"; }
}
# a block that leaves a port-forward and $TOKEN behind, in this shell
play_here() {
  local block
  block=$(printed "$1") || stop_here "no block"
  forwarded_no_more
  # the guide's "kill %1" is done above
  block=${block//'kill %1'/}
  cd "$T/work" || exit 1
  eval "$block" > "$T/out" 2>&1 || { tail -15 "$T/out" >&2; stop_here "the block with \"$1\" failed"; }
  PF=$!
  export TOKEN
  cd "$REPO" || exit 1
}
forward() {
  forwarded_no_more
  kubectl port-forward service/vejas "$PORT_HTTP:8686" "$PORT_INGEST:8787" >/dev/null 2>&1 &
  PF=$!
  for _ in $(seq 100); do curl -sf -m 2 "localhost:$PORT_HTTP/healthz" >/dev/null && return 0; sleep 0.2; done
  stop_here "no answer through the port-forward"
}
api() { curl -s -m 10 -H "Authorization: Bearer $TOKEN" "$@"; }
rolled() { kubectl rollout status deployment/vejas --timeout 180s >/dev/null 2>&1 || stop_here "the rollout does not end"; }
# pods FIELD [SELECTOR]: that field of each pod that is not on its way out
pods() {
  kubectl get pods -l "${2:-app.kubernetes.io/name=vejas}" --no-headers -o "custom-columns=GONE:.metadata.deletionTimestamp,IS:$1" |
    awk '$1 == "<none>" {print $2}'
}
nodes_of() { pods .spec.nodeName "$1" | sort -u | wc -l | tr -d ' '; }
bus() {
  kubectl exec deployment/nats-box -- nats --server nats://nats:4222 --user vejas \
    --password "$(kubectl get secret vejas-bus -o jsonpath='{.data.password}' | base64 -d)" "$@"
}
bus_last() { bus stream get VEJAS --last-for vx.checked 2>&1; }

say "a cluster of three nodes, $CLUSTER"
printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes: [{role: control-plane}, {role: worker}, {role: worker}, {role: worker}]\n' > "$T/kind.yaml"
"$KIND_BIN" create cluster --name "$CLUSTER" --config "$T/kind.yaml" --kubeconfig "$KUBECONFIG" --wait 120s >"$T/out" 2>&1 ||
  { tail -5 "$T/out" >&2; stop_here "no cluster"; }
"$REAL_DOCKER" tag "$IMAGE" "$NEXT"
"$KIND_BIN" load docker-image "$IMAGE" "$NEXT" --name "$CLUSTER" >/dev/null 2>&1 || stop_here "the images are not loaded"
cp -r "$REPO/deploy" "$T/work/"

say "one instance: a flow that answers"
start=$SECONDS
play "helm repo add nats"
play "helm install vejas"
play_here "api/hello/Ada"
is '{"message":"Hello, Ada"}' "$(cat "$T/out")" "the guide's first answer, $((SECONDS - start)) s after its first command"
is 1 "$(kubectl get deployment vejas -o jsonpath='{.status.readyReplicas}')" "instance ready"
is 10001 "$(kubectl exec deployment/vejas -- id -u)" "the runtime is not root"

say "a webhook through the bus"
play "connectors-1"
play_here "/ingest/orders"
matches -E '"large": ?true' < "$T/out" && ok "the order of 600 is large" || { ko "not what the flow sent"; tail -c 600 "$T/out" >&2; }
play "surface/set"
matches -F '"ok":true' < "$T/out" && ok "LIMIT set to 700" || ko "surface/set: $(cat "$T/out")"
kubectl delete pod -l app.kubernetes.io/name=vejas --wait >/dev/null
rolled; forward
api "localhost:$PORT_HTTP/surface" | matches -E '"value": ?700' && ok "the pod is deleted, LIMIT is still 700" || ko "LIMIT is not 700 after the pod"
curl -s -m 10 -o /dev/null -d '{"id": "A-2", "total": 650}' "localhost:$PORT_INGEST/ingest/orders"
sleep 2
bus_last | matches -E '"large": ?false' && ok "and runs: 650 is not large" || ko "the new pod does not run 700"

say "with hosts set, the pod still answers by its address"
play_hosts() { (cd "$T/work" && helm upgrade vejas deploy/helm/vejas -f values.yaml "$@" >/dev/null) || stop_here "helm upgrade $*"; rolled; }
play_hosts --set 'hosts={vejas.example}'
ip=$(pods .status.podIP | head -1)
forward
is 200 "$(api -o /dev/null -w '%{http_code}' -H "Host: $ip:8686" "localhost:$PORT_HTTP/metrics")" "/metrics asked by the pod's address"
is 403 "$(api -o /dev/null -w '%{http_code}' -H 'Host: other.example' "localhost:$PORT_HTTP/metrics")" "/metrics asked by another name"

say "three instances on three servers"
forwarded_no_more
play "kubectl delete pvc"
play "three.yaml"
rolled
is 3 "$(nodes_of app.kubernetes.io/name=vejas)" "nodes that hold a Vejas pod"
is 3 "$(nodes_of app.kubernetes.io/component=nats)" "nodes that hold a NATS server"
is 1 "$(kubectl get pdb vejas -o jsonpath='{.spec.maxUnavailable}')" "the disruption budget's maxUnavailable"
kubectl rollout status deployment/nats-box --timeout 120s >/dev/null
is 3 "$(bus stream info VEJAS --json | tr -d ' \n' | grep -o '"num_replicas":[0-9]*' | cut -d: -f2)" "copies of the stream"
bus consumer add VEJAS e2e --pull --filter vx.checked --deliver all --ack none --defaults >/dev/null || stop_here "no consumer"

# killed POD CONTAINER: SIGKILL on its node, and the wait for the kubelet to
# start it again. Not a forced deletion of the pod: that can start a second NATS
# server on the volume while the first still runs.
killed() {
  local node id
  node=$(kubectl get pod "$1" -o jsonpath='{.spec.nodeName}')
  id=$("$REAL_DOCKER" exec "$node" crictl ps -q --label "io.kubernetes.pod.name=$1" --label "io.kubernetes.container.name=$2")
  [ -n "$id" ] || stop_here "no container $2 in $1"
  # crictl gives up on a stop of no time and says so: the restart below shows it
  "$REAL_DOCKER" exec "$node" crictl stop --timeout 0 "$id" >/dev/null 2>&1
  for _ in $(seq 100); do
    restarts=$(kubectl get pod "$1" -o jsonpath="{.status.containerStatuses[?(@.name==\"$2\")].restartCount}")
    [ "${restarts:-0}" -ge 1 ] && return 0
    sleep 0.2
  done
  ko "$1 was not killed, or is not started again"
}

say "a numbered load, with pods killed and an upgrade"
# sends order n-1, n-2 ... each until it is answered 202, until /tmp/stop
cat > "$T/load.sh" <<'SH'
post() {
  exec 3<>/dev/tcp/vejas/8787 || return 1
  printf 'POST /ingest/orders HTTP/1.1\r\nHost: vejas\r\nContent-Length: %s\r\nConnection: close\r\n\r\n%s' "${#1}" "$1" >&3
  read -r -t 4 line <&3 && [[ $line == *" 202 "* ]]
}
export -f post
n=0 again=0
while [ ! -e /tmp/stop ]; do
  n=$((n + 1))
  until timeout 5 bash -c 'post "$1"' - "{\"id\": \"n-$n\", \"total\": 1}" 2>/dev/null; do again=$((again + 1)); sleep 0.2; done
  sleep 0.02
done
echo "sent=$n again=$again"
SH
kubectl run load --image="$IMAGE" --restart=Never --command -- bash -c "$(cat "$T/load.sh")" >/dev/null
kubectl wait --for=condition=Ready pod/load --timeout 60s >/dev/null || stop_here "the load does not start"
sleep 10
victim=$(pods .metadata.name | head -1)
killed "$victim" vejas
ok "killed the runtime of $victim"
sleep 10
leader=$(bus stream info VEJAS --json | tr -d ' \n' | grep -o '"leader":"[^"]*"' | cut -d'"' -f4)
killed "$leader" nats
ok "killed the NATS server $leader, which led the stream"
if ! kubectl rollout status statefulset/nats --timeout 180s >/dev/null 2>&1; then
  ko "the NATS server does not come back"
  { kubectl get pods -o wide; kubectl describe pod "$leader" | tail -15; kubectl logs "$leader" -c nats --tail 25; } >&2
fi
sleep 10
mkdir -p "$T/work/flows-3" && cp "$T/work/flows/"*.vjs "$T/work/flows-3/"
sed -i 's/large: total > LIMIT}/large: total > LIMIT, v: 3}/' "$T/work/flows-3/orders.vjs"
kubectl create configmap flows-3 --from-file="$T/work/flows-3/" >/dev/null
sed -i 's/flows: flows-2/flows: flows-3/' "$T/work/values.yaml"
RUN_IMAGE=$NEXT play_hosts
ok "upgraded to flows-3 and the image $NEXT"
is "$NEXT" "$(pods '.spec.containers[0].image' | sort -u)" "the image of the pods"
sleep 10
kubectl exec load -- touch /tmp/stop
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/load --timeout 60s >/dev/null || stop_here "the load does not end"
result=$(kubectl logs load | tail -1)
sent=${result#sent=}; sent=${sent%% *}
: > "$T/emitted"
seen=0
for _ in $(seq 30); do
  bus consumer next VEJAS e2e --count 1000 --raw --timeout 3s >> "$T/emitted" 2>/dev/null
  seen=$(grep -o '"n-[0-9]*"' "$T/emitted" | sort -u | wc -l | tr -d ' ')
  [ "$seen" -ge "$sent" ] && break
done
lines=$(grep -c '"n-[0-9]*"' "$T/emitted")
echo "  numbers: $result, emitted=$lines distinct=$seen copies=$((lines - seen)) by_flows_3=$(grep -c '"v":3' "$T/emitted")"
is "$sent" "$seen" "every number sent came out"
[ "$(grep -c '"v":3' "$T/emitted")" -gt 0 ] && ok "the new flow ran" || ko "the new flow did not run"
kubectl delete pod load >/dev/null

say "an image of one's own"
play "docker build"
rolled; forward
is registry.example.com/shop:1 "$(kubectl get deployment vejas -o jsonpath='{.spec.template.spec.containers[0].image}')" "the image"
is '{"message":"Hello, Bo"}' "$(api "localhost:$PORT_HTTP/api/hello/Bo")" "its flow answers"

say "a secret, then governed mode"
play "shop-secrets --from-literal"
rolled
is s3cr3t "$(kubectl exec deployment/vejas -- printenv VEJAS_SECRET_SHOP_KEY)" "the secret in the pod"
play "governed: true"
rolled; forward
is 409 "$(api -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -d '{"file": "flows/orders.vjs", "name": "LIMIT", "value": 800}' "localhost:$PORT_HTTP/surface/set")" "a write in governed mode"
forwarded_no_more

say "removal"
before=$(bus stream info VEJAS --json | tr -d ' \n' | grep -o '"messages":[0-9]*' | cut -d: -f2)
# the guide's first line of the removal, alone, then all of it
(cd "$T/work" && helm uninstall vejas --wait >/dev/null) || stop_here "helm uninstall"
after=$(bus stream info VEJAS --json | tr -d ' \n' | grep -o '"messages":[0-9]*' | cut -d: -f2)
[ "${after:-0}" -ge "${before:-1}" ] && ok "the release is gone, the bus keeps its $after messages" || ko "the bus had $before messages, it has $after"
is 2 "$(kubectl get configmap flows-2 flows-3 --no-headers 2>/dev/null | wc -l | tr -d ' ')" "the ConfigMaps stay"
block=$(printed "kubectl delete secret vejas-bus") && (cd "$T/work" && bash -ec "$block") >"$T/out" 2>&1 || { tail -5 "$T/out" >&2; ko "the removal block failed"; }
is "" "$(kubectl get pvc -o name)" "no volume is left"
is "" "$(kubectl get secret vejas-bus vejas-tokens shop-secrets -o name 2>/dev/null)" "nor a secret"

echo
[ $fail -eq 0 ] && echo "the guide holds (${SECONDS}s)" || echo "FAILED (${SECONDS}s)"
exit $fail
