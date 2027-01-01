# Golden-traffic curation

Fixtures written by hand go stale; real traffic is the truth. Golden
curation turns **one real event into a permanent test** in one click:

- In the panel's Activity page, open an event and choose **Save as a test**
  on a flow's hop (or `POST /events/golden`).
- The runtime re-runs the flow on that event **now** and captures the
  actual emits as the expectation.
- What lands is a file: `tests/vjs/curated_<flow>_<n>.json` — input event +
  expected emits — which `vejas-runtime vjs-test` (and CI) runs forever.
  `<n>` is the first free number: a case saved never replaces another.

A flow that reads `received()` gets in its case the instant its event arrived,
`"received": "2027-01-01T00:39:12.123Z"`, and gives the same on every later
run. A case written by hand says it too: without it the case fails.

That closes the expert→CI loop: the domain expert who *recognizes* a
representative case doesn't write a test — they point at reality, and the
platform freezes it. When a flow's behavior must change, time-travel and
canary say *what* changes against history
([changing safely](change-safely.md)); the curated cases say *what must
never change*.

In a cluster, curation is refused on instances that hold no write access to
the root (the cluster guard) — curate where the files live.
