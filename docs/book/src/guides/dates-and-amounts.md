# Dates and amounts

A system writes a date its own way, often in local time, and the next one wants
another. A flow reads it, compares it, moves it and writes it again, in the
right time zone, or says why it cannot. The functions are listed in the
[language reference](../reference/vejascript.md); this page says how they read
and write, then gives recipes.

## Instants and days

A time is a text that compares as time does. There is no date type, so events,
traces, emits and tests show it as it is.

- **An instant** is `2026-11-27T10:15:00.000Z`: UTC, three digits after the
  second.
- **A day** is `2026-11-27`: a day of the calendar, in no zone.

Two instants, or two days, compare with `<`, `==` and `>` as the moments do. A
time that an event brings may be written otherwise
(`2026-11-27T11:15:00+01:00`): every function takes it, and `time()` gives the
instant to compare.

A local time with no offset (`2026-11-27T11:15:00`) is neither, and `time(x)`
fails on it. Read it in its zone:
`time(x, "yyyy-MM-dd'T'HH:mm:ss", "Europe/Paris")`.

## No clock

A flow has no `now()`. A message can run more than once (a redelivery, a dead
letter that is replayed, a preview, a canary, a golden test), and each run has
to give the same. A bus message that has a time gives it in milliseconds:
`time(envelope.time, "milliseconds")`.

## Patterns of dates

| letters | |
|---|---|
| `yyyy` | year, four digits |
| `yy` | 00 to 68 is 20xx, 69 to 99 is 19xx |
| `MM`, `M` | month |
| `MMM` | `Jan` to `Dec`, in English |
| `dd`, `d` | day of the month |
| `DDD` | day of the year, 001 to 366 |
| `EEE` | `Mon` to `Sun`, in English; read, it has to be that of the day |
| `HH`, `H` | hour, 0 to 23 |
| `hh`, `h`, with `a` | hour, 1 to 12, with AM or PM |
| `mm`, `m` | minute |
| `ss`, `s` | second |
| `S` to `SSSSSSSSS` | digits of the fraction of a second: read, kept to the millisecond; written past it, zeros |
| `XXX`, `XX` | offset: `+01:00`, `+0100`, and `Z` for UTC |

A single letter reads one or two digits and writes no zero in front. Text
between quotes stands for itself (`'T'`, and `''` is a quote), and so does any
character that is no letter, digits among them: `yyyy-MM-01` writes the first
day of the month. The whole text has to read, and no space is skipped.

A pattern that has no hour reads the start of the day.

## Zones

A zone is a name of the IANA database (`Europe/Paris`), `UTC`, or an offset
(`+01:00`). The database is the one built into the program, never the
machine's, so that two instances and a test give the same. A country that
changes its clocks comes with the next release.

- A local time that the clocks **skip** (02:30 on the last Sunday of March in
  Paris) is read as if they had not moved yet: 03:30 of that day.
- A local time that they **show twice** is the first of the two.

## What is refused

A pattern, a zone, a duration or a unit that the source writes, as a literal or
as an UPPERCASE constant that the flow sets once, is looked at when the file
loads. One that a run computes is looked at by the same rules then. Refused,
because each would give a wrong date with nothing said:

- `mm` away from its hour (`dd/mm/yyyy`): the month is `MM`.
- `MM` right after an hour (`HH:MM`): the minutes are `mm`.
- `ss` with no minutes (`HH:ss`).
- A fraction away from its seconds (`HH:mm:SS`).
- `hh` or `h` without `a`.
- `YYYY`, the year of a week, and `DD`, which is not the day of the month.
- A letter that is not in the table, a quote left open, a part written twice.
- A pattern to read with no year, no month or no day; with neither an offset
  nor a zone, or with both.

To write the minutes or the seconds alone, take them out of a whole time:
`slice(format(at, "HH:mm:ss", "Europe/Paris"), 6)` is the seconds.

A value that does not read fails the run, and `try` / `catch` takes it. null as
the first value gives null; a null pattern, zone, duration or unit fails.

## Numbers

`format(n, pattern)` writes a number: `0` is a digit that is always written,
`#` one that is written if there is one, `,` in the whole part groups by three,
`.` begins the decimals. It rounds as `round` does, and never cuts a number
that has more digits than the pattern. A number below zero has its minus in
front. A currency or a unit goes around it, in an f-string. A text is not a
number: `num()` makes one.

## Recipes

Each flow below is shown with an event and with what `vejas-runtime vjs-run`
prints for it.

### A local time, as a date and as an instant

```json
{"ordered": "27/11/2026 11:15"}
```

```vjs
# flow: local_time
source "vx.shop.orders"

at = time(ordered, "dd/MM/yyyy HH:mm", "Europe/Paris")
emit "vx.erp.orders", {date: format(at, "yyyyMMdd", "Europe/Paris"), at: at}
```

```text
emit vx.erp.orders {"at":"2026-11-27T10:15:00.000Z","date":"20261127"}
```

### A due date, its reminder and the end of the month

```json
{"invoiced": "2027-01-31"}
```

```vjs
# flow: due_date
source "vx.billing.invoices"

PAID_IN = "30 days"
REMIND_BEFORE = "1 week"

due = later(invoiced, PAID_IN)
month_end = earlier(later(format(due, "yyyy-MM-01"), "1 month"), "1 day")
emit "vx.billing.dates", {due: due, reminder: earlier(due, REMIND_BEFORE), month_end: month_end}
```

```text
emit vx.billing.dates {"due":"2027-03-02","month_end":"2027-03-31","reminder":"2027-02-23"}
```

A month added to a day that the next month lacks gives the last day of that one:
`later("2026-01-31", "1 month")` is `"2026-02-28"`.

### Tomorrow at 8:00, over a change of the clocks

The clocks of Paris go forward on 28 March 2027. Take the day of the instant,
add one day to it, then read 8:00 of that day in the zone.

```json
{"received_at": "2027-03-27T18:00:00+01:00"}
```

```vjs
# flow: tomorrow_at_eight
source "vx.plant.requests"

ZONE = "Europe/Paris"

tomorrow = later(format(received_at, "yyyy-MM-dd", ZONE), "1 day")
at = time(f"{tomorrow} 08:00", "yyyy-MM-dd HH:mm", ZONE)
emit "vx.plant.schedule", {at: at, hours: between(received_at, at, "hours")}
```

```text
emit vx.plant.schedule {"at":"2027-03-28T06:00:00.000Z","hours":13}
```

### The age of an order, against a limit

```json
{"id": "A-42", "ordered_at": "2026-11-27T11:15:00+01:00", "shipped_at": "2026-11-28T13:45:00+01:00"}
```

```vjs
# flow: late_orders
source "vx.shop.shipments"

LIMIT_HOURS = 24

age = between(ordered_at, shipped_at, "hours")
if age > LIMIT_HOURS:
  emit "vx.shop.late", {id: id, hours: age}
end
```

```text
emit vx.shop.late {"hours":26.5,"id":"A-42"}
```

### Seconds since 1970, from a sensor

```json
{"sensor": "t-7", "epoch": 1795774500}
```

```vjs
# flow: sensor_time
source "vx.plant.readings"

taken = time(epoch, "seconds")
emit "vx.plant.timed", {sensor: sensor, taken: taken, local: format(taken, "dd/MM/yyyy HH:mm", "Europe/Paris")}
```

```text
emit vx.plant.timed {"local":"27/11/2026 11:15","sensor":"t-7","taken":"2026-11-27T10:15:00.000Z"}
```

### Seconds since 1970, for a system that wants them

```json
{"id": "A-42", "ordered_at": "2026-11-27T11:15:00+01:00"}
```

```vjs
# flow: as_epoch
source "vx.shop.orders"

seconds = between("1970-01-01T00:00:00Z", ordered_at, "seconds")
emit "vx.legacy.orders", {id: id, ordered: seconds}
```

```text
emit vx.legacy.orders {"id":"A-42","ordered":1795774500}
```

### A line of fixed width

```json
{"record": "CUST00042Ada", "order": 7}
```

```vjs
# flow: fixed_width
source "vx.legacy.records"

code = slice(record, 0, 4)
customer = num(slice(record, 4, 9))
name = slice(record, 9)
emit "vx.erp.lines", {code: code, customer: customer, name: name, line: f"ORD{format(order, "000000")}"}
```

```text
emit vx.erp.lines {"code":"CUST","customer":42,"line":"ORD000007","name":"Ada"}
```

### An amount with a decimal comma, both ways

```json
{"price": "1234,50", "total": 1499.9}
```

```vjs
# flow: decimal_comma
source "vx.shop.prices"

price = num(replace(price, ",", "."))
total = replace(format(total, "0.00"), ".", ",")
emit "vx.erp.prices", {price: price, total: total}
```

```text
emit vx.erp.prices {"price":1234.5,"total":"1499,90"}
```

### A text that is no date

The message goes to a subject of its own, with the reason.

```json
{"id": "A-43", "ordered": "next Friday"}
```

```vjs
# flow: dates_to_check
source "vx.shop.orders"

try:
  at = time(ordered, "dd/MM/yyyy", "Europe/Paris")
  emit "vx.erp.orders", {id: id, at: at}
catch e:
  emit "vx.shop.to_check", {id: id, why: e.error}
end
```

```text
emit vx.shop.to_check {"id":"A-43","why":"line 5: time: a text of 11 characters does not read by the pattern \"dd/MM/yyyy\": its character 1 does not begin `dd`"}
```
