# ADR-0057: a Helm chart

Status: Accepted (2027-01-01)

## Context

Kubernetes is where many teams run what they operate. Running the runtime there
asks for choices that are easy to get wrong: probes, a stop that loses nothing,
what holds the files, what is kept when a pod goes.

## Decision

The repository holds a chart, `deploy/helm/vejas`.

1. **A Deployment, with no volume of its own.** All that lasts is on the bus.
   `VEJAS_CLUSTER=1` always, with one instance too, so that a value approved in
   the panel is a version on the bus and outlives its pod.
2. **The bus is a release of its own**, as its life is. The chart holds no chart
   of others: `bus.servers` is asked for, and the guide gives the values of the
   NATS chart for one server and for three.
3. **Files come from ConfigMaps**, one per folder, or from an image built on
   ours. The runtime does not watch its files, and the kubelet updates a mounted
   ConfigMap by itself, so a change is a ConfigMap under a new name: the pods
   are replaced one by one, and `helm rollback` goes back.
4. **No password or token is a value.** The chart takes the names of Secrets.
5. **Probes**: liveness on `/healthz`, readiness on `/readyz`. A stop drains for
   3 s, then ends the runs in hand (`VEJAS_STOP_SECS`), within 15 s.
6. **Wrong values are refused at the render**, with a sentence that says what to
   write; a key the chart does not know is refused by its schema.
7. The chart's versions are the runtime's. It needs 0.11.0 or later: an older
   runtime has no `/readyz` and ignores what the chart sets.

CI lints it, compares its renders with kept ones, and plays the guide in a
`kind` cluster on the image built from the checkout (`e2e/helm.sh`).

## Consequences

- A ConfigMap holds 1 MiB and no folders: `packages/` and large workspaces take
  an image.
- A bus outage leaves the Service with no endpoint, as `/readyz` means it: a
  sender of webhooks sees the ingress's error and sends again.
- No operator, no resource per flow, no autoscaling, no NetworkPolicy, no
  ServiceMonitor, no TLS in the pods: these are the cluster's, or later.
- The chart is installed from a clone of the repository. Publishing it beside
  the image is a step of a release that is not made yet.

## Alternatives considered

- **The NATS chart as a dependency**: fewer commands, and the state of the bus
  would live and die with the application's release.
- **A StatefulSet, a PVC or git-sync**: nothing to keep on a pod, and two pods
  could run different files.
