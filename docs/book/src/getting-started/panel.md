# The panel

One HTML page embedded in the runtime, at `http://localhost:8686`. No build
step, no dependency. It is the human side of the platform: a domain expert
reads a flow and corrects its meaning, an operator follows events and handles
what failed, and neither has to become a flow developer.

Everything it shows is derived from the code. Change a file and the page
follows.

## Where things are

A menu on the left lists the pages:

- **Map**: every connector, subject, flow and service, from where events come
  in to where they go. Pick a subject to follow its path. The link
  `#focus=f:<flow>` opens the map on a flow's path.
- **Flows**: one page per flow, for the domain expert.
- **Watch**: Activity and To review, for the operator. The number next to To
  review counts the dead letters and the changes waiting for a decision. Past
  99 it reads 99+, and its place is kept when there is none, so that on a
  narrow screen, where the menu sits above the page, a new count moves
  nothing.
- **Setup**: connectors, services and secrets.

Rules (detects) have their own list in the menu and their place on the map.

## When something does not work

At the top of the menu, the panel counts the units that work: flows,
connectors and rules, for example "6 of 7 units work". The others are named
under it, worst first (`stopped`, `held`, `waiting`, `failing`, see
[observability](../guides/observability.md)), each with the first line of its
error and its age, and a link to its page.

While the bus is away the menu says it once, "No connection to the bus since
10:02", with the reason, and does not name the units that only wait for it.
Those that are stopped or held for another reason stay named. The page of a
waiting unit says that the connection to the bus is down. A unit that was
removed leaves the panel once its run has ended.

When the runtime gives no answer twice in a row, a band at the top says since
when, and what is shown is greyed. The page asks again every 5 seconds, then
every 15, until it answers. When the bus does not answer, **To review** says so
in place of the dead letters and the proposals. When the dead-letter queue
holds 80 % of the letters it can, one line says so above them.

## A flow's page

A flow reads top to bottom, in the order it runs:

1. **Receives**: the subject it listens to, who publishes it, and the event
   fields it reads, with their values in the sample event.
2. **Computes**: each value it makes, what it gives with the sample, and how
   it is made.
3. **Calls**: the services it uses and what they give back.
4. **Checks**: its conditions, as sentences ([the rules view](../guides/rules-view.md)).
5. **Sends**: the subject it publishes on, with which fields, and who reads it.

The business values (thresholds, transcoding tables, lists) appear in yellow,
with a pencil, where the flow uses them. A click opens the value with the
comment written above it in the code. Change one thing, then choose **Check on
recent events**: the runtime replays the last real events with the new value
and shows which ones would change, and how. **Make it live** writes the value
through the same audited path agents use (`/surface/set`) and the flow
reloads. In [governed mode](../guides/governed-mode.md) the button reads
**Propose this change**: nothing is written until someone approves the proposal
it makes. A connector's settings are then changed in the repository.

The field keeps the type of the value: a number stays a number, `true` and
`false` stay booleans, and a text stays a text, with any `|` in it. A list is
typed on one line, its items between commas, when they are all texts or all
numbers and none is empty, holds a comma or a line break, or has a space at an
end. Any other list is shown one item a line: change it in the code.

Credential-shaped names are masked (single-sourced pattern,
[ADR-0017](../decisions.md)). With `VEJAS_TOKEN` set, the panel asks for the
token on the first write and keeps it in the page's memory only. A token that
the runtime refuses is forgotten and asked again, and what you typed stays.

Values that wire the flow to the bus, such as the subject it sends to, sit
under **Technical settings**. **Open the code** shows the whole script, and
**Edit the sample** the event the page computes with. **Save the code** writes
over the text the editor read. When the file changed since, the editor says so:
**See the difference** shows what saving over it would change, and only **Save
over it** then writes.

## Activity

Each event the runtime handled, newest first, one row per event: the time,
whether it went through, and the path it took through connectors and flows,
with retries counted as attempts. Open a row to follow the event hop by hop,
with what each hop received and the statements it ran
([ADR-0034](../decisions.md)). Find an event by any value it carried, or by its
trace id. A hop that went through can be kept as a golden test
([golden traffic](../guides/golden-traffic.md)).

## To review

- **Proposed changes**: in governed mode, each proposal with its
  id, the whole change it makes and its evidence, to approve or reject with
  the approval token. Approve opens a confirmation that names the proposal
  ([governed mode](../guides/governed-mode.md)).
- **Dead letters**: events a connector or a flow could not handle, kept
  instead of lost. Fix the cause, then replay them
  ([DLQ & replay](../guides/dlq-replay.md)).

The page does not move on its own. What arrives while it is open waits
behind "N new: show", and joins the end of the page when you ask, under
"New since the page opened": a card already drawn keeps its place.

## Setup

**Connectors** lists how events come in and go out. A connector's page holds
its settings (saving one restarts it), the secrets it uses and a connection
test. **Services** shows what each service receives, computes and gives back,
and which flows call it. **Secrets** lists every reference with its status;
values are write-only. **New flow** and **New connector** take a sentence, and
an agent writes the file.
