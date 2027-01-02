# Kubernetes

## A flow that answers

You need a cluster (Kubernetes 1.27 or later), `kubectl`, `helm`, a clone of
the repository, and Vejas 0.11.0 or later. A NATS server comes first, with a
password, from [its own chart](https://github.com/nats-io/k8s/tree/main/helm/charts/nats):

```sh
kubectl create secret generic vejas-bus --from-literal=user=vejas --from-literal=password=k$(openssl rand -hex 32)
kubectl create secret generic vejas-tokens --from-literal=VEJAS_TOKEN=$(openssl rand -hex 32) --from-literal=VEJAS_READ_TOKEN=$(openssl rand -hex 32)
cat > nats.yaml <<'END'
config:
  jetstream:
    enabled: true
  merge:
    authorization:
      users:
        - user: << $BUS_USER >>
          password: << $BUS_PASSWORD >>
container:
  env:
    BUS_USER: {valueFrom: {secretKeyRef: {name: vejas-bus, key: user}}}
    BUS_PASSWORD: {valueFrom: {secretKeyRef: {name: vejas-bus, key: password}}}
END
helm repo add nats https://nats-io.github.io/k8s/helm/charts/
helm install nats nats/nats --version 2.15.4 -f nats.yaml --wait
```

Then a flow, in a ConfigMap, and Vejas:

```sh
mkdir -p flows
cat > flows/hello.vjs <<'END'
# flow: hello
api "GET /hello/{name}"

respond 200, {message: f"Hello, {name}"}
END
kubectl create configmap flows-1 --from-file=flows/
kubectl patch configmap flows-1 -p '{"immutable":true}'
cat > values.yaml <<'END'
workspace: {flows: flows-1}
bus:
  servers: [nats://nats:4222]
END
helm install vejas deploy/helm/vejas -f values.yaml --wait
```

Ask it:

```sh
kubectl port-forward service/vejas 8686 8787 > /dev/null &
TOKEN=$(kubectl get secret vejas-tokens -o jsonpath='{.data.VEJAS_TOKEN}' | base64 -d)
sleep 2
curl -sS -H "Authorization: Bearer $TOKEN" http://localhost:8686/api/hello/Ada
```

It answers `{"message":"Hello, Ada"}`. The panel is on
<http://localhost:8686>.

## A webhook through the bus

An `http-in` connector takes a webhook and puts it on the bus. A flow reads it
there. Folders have a ConfigMap each, and a change of a file is a ConfigMap
under a new name:

```sh
mkdir -p connectors
cat > connectors/webhook.vjs <<'END'
# connector: webhook
driver "http-in"
PORT = 8787
END
cat > flows/orders.vjs <<'END'
# flow: orders
source "vx.orders"

LIMIT = 500

emit "vx.checked", {id: id, large: total > LIMIT}
END
kubectl create configmap connectors-1 --from-file=connectors/
kubectl create configmap flows-2 --from-file=flows/
kubectl patch configmap connectors-1 -p '{"immutable":true}'
kubectl patch configmap flows-2 -p '{"immutable":true}'
cat > values.yaml <<'END'
workspace: {flows: flows-2, connectors: connectors-1}
bus:
  servers: [nats://nats:4222]
END
helm upgrade vejas deploy/helm/vejas -f values.yaml --wait
```

The pods were replaced, so start the port-forward again, then post an order and
read what the flow sent, with the `nats` command that the bus's chart installs
(the panel shows the run too):

```sh
kill %1
kubectl port-forward service/vejas 8686 8787 > /dev/null &
sleep 2
curl -sS -d '{"id": "A-1", "total": 600}' http://localhost:8787/ingest/orders
sleep 2
PASSWORD=$(kubectl get secret vejas-bus -o jsonpath='{.data.password}' | base64 -d)
kubectl exec deployment/nats-box -- nats --user vejas --password "$PASSWORD" stream get VEJAS --last-for vx.checked
```

A value changed in the panel, or through the API, is kept on the bus: every
instance runs it, and a pod that is replaced runs it again.

```sh
curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"file": "flows/orders.vjs", "name": "LIMIT", "value": 700}' http://localhost:8686/surface/set
```

Write it into your files too. When the file of a flow changes, the file runs
and the value changed in the panel waits; after ten minutes it is dropped
([change safely](change-safely.md)).

## Three instances on three servers

For production: three NATS servers on three nodes, three copies of what the bus
keeps, and instances that take over from each other
([clustering](clustering.md)). Start with an empty bus. This removes the one
made above, with all that it holds (a bus that already holds data is raised
[in place](clustering.md#a-bus-of-three-servers)):

```sh
helm uninstall vejas --wait
helm uninstall nats --wait
kubectl delete pvc -l app.kubernetes.io/instance=nats
```

```sh
cat > three.yaml <<'END'
config:
  cluster: {enabled: true, replicas: 3}
podTemplate:
  topologySpreadConstraints:
    kubernetes.io/hostname: {maxSkew: 1, whenUnsatisfiable: DoNotSchedule}
END
helm install nats nats/nats --version 2.15.4 -f nats.yaml -f three.yaml --wait
cat > values.yaml <<'END'
replicas: 3
workspace: {flows: flows-2, connectors: connectors-1}
bus:
  servers: [nats://nats-0.nats-headless:4222, nats://nats-1.nats-headless:4222, nats://nats-2.nats-headless:4222]
  copies: 3
END
helm install vejas deploy/helm/vejas -f values.yaml --wait
```

The chart of NATS gives each server the size of its volume as the most it keeps
(`max_file_store`; `config.jetstream.fileStore.pvc.size`, 10Gi). A server past it
follows no stream any more, so give the stream of the messages a limit well below
it, under `env` in `values.yaml`:
`{name: VEJAS_STREAM_MAX_BYTES, value: "6000000000"}`. Full, it refuses what comes
and loses nothing ([how it is said](observability.md#a-stream-that-fills)).

For the resources of a NATS server in production, see
[its chart](https://github.com/nats-io/k8s/tree/main/helm/charts/nats#nats-container-resources).

## Your own image

ConfigMaps suit the first steps. A project has its files in git and builds an
image on ours: it is versioned and rolled back as one thing, holds `packages/`,
and has no limit of 1 MiB a folder.

```sh
cat > Dockerfile <<'END'
FROM ghcr.io/cpoder/vejas-runtime:v0.11.0
COPY flows/ /workspace/flows/
COPY connectors/ /workspace/connectors/
END
docker build -t registry.example.com/shop:1 .
docker push registry.example.com/shop:1
sed -i 's|^workspace:.*|image: {repository: registry.example.com/shop, tag: "1"}\nworkspace: {fromImage: /workspace}|' values.yaml
helm upgrade vejas deploy/helm/vejas -f values.yaml --wait
```

For a private registry, name its Secret in `image.pullSecrets`.

`environment: prod` in the values sets `VEJAS_ENVIRONMENT`. The files of
[`environments/`](two-machines.md) come with your image (add
`COPY environments/ /workspace/environments/`): the ConfigMaps hold the four
folders of units only.

## Secrets

A flow reads `secret("shop/key")`. Give it as a variable of a Secret of your
own:

```sh
kubectl create secret generic shop-secrets --from-literal=VEJAS_SECRET_SHOP_KEY=s3cr3t
echo 'envFrom: [{secretRef: {name: shop-secrets}}]' >> values.yaml
helm upgrade vejas deploy/helm/vejas -f values.yaml --wait
```

After a change of the Secret:
`kubectl rollout restart deployment vejas`. For Vault, set `VAULT_ADDR` and
`VAULT_TOKEN` under `env`.

## Governed mode

Agents propose and a person approves ([governed mode](governed-mode.md)). The
Secret of the tokens takes two more:

```sh
kubectl patch secret vejas-tokens -p "{\"stringData\":{\"VEJAS_APPROVAL_TOKEN\":\"$(openssl rand -hex 32)\",\"VEJAS_AGENT_TOKEN\":\"$(openssl rand -hex 32)\"}}"
echo 'governed: true' >> values.yaml
helm upgrade vejas deploy/helm/vejas -f values.yaml --wait
```

## Upgrade

- **Your files**: make `flows-3`, name it in `values.yaml`, `helm upgrade`.
  Keep `flows-2`: `helm rollback vejas` goes back to it.
- **Vejas**: read [Upgrade](upgrading.md), check out the new version of the
  repository, and run `helm upgrade` with the same `values.yaml`.

The pods are replaced one by one, and a message in hand is run again: a system
that is sent to can get one twice.

## When it does not start

`helm` refuses a `values.yaml` that lacks something and says what to write.
After that:

| You see | Look at |
|---|---|
| `CreateContainerConfigError` | `kubectl describe pod`: a Secret, or a key of one, is missing |
| `ImagePullBackOff` | `image.tag`, `image.pullSecrets` |
| a pod that is never ready | `kubectl logs deployment/vejas`: most often the bus's address or password |
| a flow that does not answer | the same log names the file that does not load, and why |

The chart writes the bus's user and password into `NATS_URL`: keep to letters
and digits, with a letter first.

## Your own bus, an ingress, names

- A bus that is there: `bus.servers`, and a Secret with `user` and `password` in
  `bus.secret`. For `tls://` servers of a private authority, a Secret with its
  `ca.crt` in `bus.caSecret`.
  A password with other characters than letters and digits is written in the
  Secret as a URL writes it (`%40` for `@`, `%2F` for `/`, `%25` for `%`).
- `ingress.host` makes an Ingress for `/ingest/` and `/api/`. The panel and
  `/mcp` stay inside the cluster. End TLS there (`ingress.tlsSecret`).
- `hosts` restricts the names that the panel and the API answer by
  ([names and pages](../reference/http-api.md#names-and-pages)). The chart adds
  the pod's address, for what scrapes `/metrics`. On an IPv6 cluster, leave it
  empty.
- Every value is in
  [`values.yaml`](https://github.com/cpoder/vejas/blob/master/deploy/helm/vejas/values.yaml).

## Remove it

```sh
helm uninstall vejas --wait
```

The bus keeps its messages, its dead letters and the values changed in the
panel: a new install on it goes on from there. Your ConfigMaps and Secrets stay.
To remove all of it, data included:

```sh
helm uninstall nats --wait
kubectl delete pvc -l app.kubernetes.io/instance=nats
kubectl delete secret vejas-bus vejas-tokens shop-secrets
kubectl delete configmap flows-1 flows-2 connectors-1
```
