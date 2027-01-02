# Wait for several messages

An order ships once it is known, paid, and set aside in the stock. Three
systems say so, each on a subject of its own and in any order. A flow runs for
one message and does not wait for another. A [detect
unit](../concepts/detects.md) waits for them, and publishes one message when
all are there. A flow reads that one.

## One message once all are there

`detects/ready.vpl`:

```vpl
# detect: ready
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    order_id: str
    total: float
event Payment:
    order_id: str
    amount: float
event Stock:
    order_id: str
    shelf: str

stream Orders = Order
    .from(Bus, topic: "vx.shop.order")
stream Payments = Payment
    .from(Bus, topic: "vx.shop.payment")
stream Stocks = Stock
    .from(Bus, topic: "vx.shop.stock")

pattern Complete =
    Order as o and Payment as p and Stock as s
    within 1h
    partition by order_id

stream Ready = Complete
    .stnm()
    .emit(order_id: o.order_id, total: o.total, paid: p.amount, shelf: s.shelf)
    .to(Bus, topic: "vx.shop.ready")
```

- `and` takes the three in any order.
- `partition by order_id` waits for each order apart from the others.
- `within 1h` is the most time there can be between the first message of an
  order and the last, by [the time each one
  carries](../concepts/detects.md#the-contract), or the time it came.
- With `.stnm()`, a message that joins a wait opens none of its own, so a
  complete order leaves nothing that waits.

`flows/ship.vjs`:

```
# flow: ship
source "vx.shop.ready"

if not seen(event.order_id):
  emit "vx.shop.ship", {order_id: event.order_id, shelf: event.shelf}
  remember event.order_id for "7d"
end
```

With `seen`, an order ships once, whatever comes twice: the order, all three
messages, or the alert itself, which [can happen after a
crash](../concepts/detects.md#each-alert-once).

The three messages come, the order last:

```text
vx.shop.payment {"order_id":"A-1","amount":40}
vx.shop.stock {"order_id":"A-1","shelf":"K7"}
vx.shop.order {"order_id":"A-1","total":40}
```

The detect publishes its message, and the flow its own:

```text
vx.shop.ready {"event_type":"Ready","timestamp":"2027-01-01T19:10:04.583Z","order_id":"A-1","total":40.0,"paid":40.0,"shelf":"K7"}
vx.shop.ship {"order_id":"A-1","shelf":"K7"}
```

### A key that one of them writes otherwise

The three have to give the order's number in a field of one name, with one
value: `17` and `"17"` are two orders. The bank calls it `ref`, and writes a
number. The stream of its payments says it as the others do, in place of the
event `Payment` and its stream:

```vpl
event BankLine:
    ref: int
    amount: float

stream Payment = BankLine
    .from(Bus, topic: "vx.shop.payment")
    .select(order_id: to_string(ref), amount: amount)
```

## Say an order that stays incomplete

An order that is not complete within the hour gives nothing in `ready`. These
lines, at the end of `detects/ready.vpl`, say it:

```vpl
pattern Incomplete =
    Order as o -> NOT Ready
    within 1h
    partition by order_id

stream Late = Incomplete
    .emit(order_id: o.order_id, total: o.total)
    .to(Bus, topic: "vx.shop.late")
```

Each order then gives `ready`, or `late` an hour after it:

```text
vx.shop.late {"event_type":"Late","timestamp":"2027-01-01T20:12:31.776Z","order_id":"A-2","total":40.0}
```

- When nothing else comes on these subjects, the hour runs from when the bus
  stored the order, and `late` comes one
  [`VEJAS_IDLE_CLOSE_SECS`](../reference/env-vars.md) after its end.
- Type the number of an order in the panel's [**Trace**
  card](observability.md#the-trace-record--one-event-hop-by-hop) to see the
  messages that came for it.
- A payment whose order never comes is another pattern of the same form,
  `Payment as p -> NOT Ready`.

## Which one to write

| The work starts when | Write |
|---|---|
| all of them are there, in any order | `A as a and B as b`, with `.stnm()` |
| `A` is there, then the others in any order | `A as a -> (B as b and C as c)` |
| one of them is there, whichever it is | [`A as x or B as x`](../concepts/detects.md#both-either-and-and-or) |
| either one comes, and it goes with the latest of the other | [`join(A, B)`](../concepts/detects.md#joins) |
| `B` has not come in time after `A` | [`A as a -> NOT B`](../concepts/detects.md#the-contract) |

To wait for as many lines as the order says, write `Order as o -> all Line as
l` and `.where(count(l) == o.lines)`, with a `.within()`. The order comes first
and has 20 lines at most. Past that, have its sender put the lines in the order.

## What waits

- What waits is in the unit's [snapshot](../concepts/detects.md#snapshot-and-resume):
  a stop or a crash of the runtime loses none of it.
- An order that waits takes [a few
  KB](../concepts/detects.md#what-it-costs) of the unit's memory until it is
  complete or its hour is over.
- The messages that give `null` as their number are those of one order to the
  unit. A message without the field belongs to none.

`e2e/wait-for-several.sh` plays this page.
