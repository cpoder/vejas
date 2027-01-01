# Texts that are not JSON

A system sends a CSV file in windows-1252, another answers in XML, a third
takes a file as it is and reads no JSON. A flow reads what they send and writes
what they take. Nothing is guessed: the flow or the declaration says the
encoding and the content type, and what cannot be sent as said is refused.

There is no function that reads a CSV or an XML by its structure: a flow works
on the text, with `split`, `slice` and `replace`.

## What comes in

A message that is not JSON is a dead letter, unless the flow reads
`unreadable` (see the [language reference](../reference/vejascript.md)). Its
`text` holds the message when the bytes are UTF-8, and its `base64` when they
are not. `decode` takes a base64 and an encoding, and gives the text.

The event is what such a message gives the flow:

```json
{"unreadable": {"error": "not JSON", "text": null, "base64": "aWQ7bmFtZTtkdWUNCkMtMTvJbOlvbm9yZTsxMi41DQpDLTI7Wm/rIJYgyXZyeTswDQo="}}
```

```vjs
# flow: read_customers_file
source "vx.files.customers"

bytes = unreadable.base64 ?? base64(unreadable.text)
text = decode(bytes, "windows-1252")

for line in split(text, "\r\n"):
  if line != "" and line != "id;name;due":
    cells = split(line, ";")
    emit "vx.customers.read", {id: cells[0], name: cells[1], due: num(cells[2])}
  end
end
```

```text
emit vx.customers.read {"due":12.5,"id":"C-1","name":"Éléonore"}
emit vx.customers.read {"due":0,"id":"C-2","name":"Zoë – Évry"}
```

`split` does not read quotes: a CSV whose fields hold the separator between
quotes needs more than this.

## Writing bytes in an encoding

`encode` takes a text and an encoding, and gives the base64 of its bytes. This
flow writes the file that an ERP takes, in windows-1252:

```json
{"orders": [{"id": "A-1", "customer": "Éléonore", "total": 12}, {"id": "A-2", "customer": "Zoë", "total": 1240.5}]}
```

```vjs
# flow: send_orders_file
source "vx.shop.orders"

text = "id;customer;total\r\n"
for order in orders:
  text = text + f"{order.id};{order.customer};{format(order.total, "0.00")} €\r\n"
end

emit "vx.erp.orders_file", encode(text, "windows-1252")
```

```text
emit vx.erp.orders_file "aWQ7Y3VzdG9tZXI7dG90YWwNCkEtMTvJbOlvbm9yZTsxMi4wMCCADQpBLTI7Wm/rOzEyNDAuNTAggA0K"
```

The emit is a JSON string. A sink with `BODY = "base64"` posts the bytes that it
holds, under the content type that its `HEADERS` say:

```
# connector: orders_file
driver "http-out"
SUBJECT = "erp.orders_file"
URL = "https://erp.example/import"
HEADERS = {"Content-Type": "text/csv; charset=windows-1252"}
BODY = "base64"
```

With `BODY = "text"` the message's characters are posted instead, in UTF-8: an
XML or a CSV that a flow writes as a text. A service of `http-rpc` takes the
same setting for its argument `body`
([composing services](../concepts/composition.md#a-service-that-answers-from-a-system)).

## A service's answer, and an answer to a caller

A service gives the body of an answer that is not JSON as a text. Where the answer's
`Content-Type` names a charset that `decode` knows, `body` is the text that it
says. Where the bytes are not UTF-8 and no such charset is named, the answer
also holds `base64`, the bytes, for `decode` with the encoding that you know.

```
# service: get_invoice
driver "http-rpc"
URL = "https://erp.example/invoices/{id}"
```

An `api` flow answers with a type of its own: the third part of `respond`. Here
the ERP answers an XML in ISO-8859-1, and the caller gets a CSV:

```
# flow: invoice_csv
api "GET /invoices/{id}/csv"

o = invoke get_invoice(id: id)
customer = split(split(o.body, "<customer>")[1], "</customer>")[0]

respond 200, f"id;customer\r\n{id};{customer}\r\n", {type: "text/csv"}
```

The caller gets status 200, `Content-Type: text/csv; charset=utf-8` and the
two lines. With a JSON type (`application/problem+json`) the value is sent as
JSON. With `base64: true` the value is the base64 of the bytes to send:
`respond 200, pdf, {type: "application/pdf", base64: true}`. The types that a
route writes are in [its description](expose-an-api.md).

## What is refused

| What | What happens |
|---|---|
| `BODY` with no `Content-Type` in `HEADERS` | the unit does not start; a flow that calls the service does not load |
| `BODY = "text"` under a `charset` that is not UTF-8 | the unit does not start, the call fails: say utf-8, or send bytes with `BODY = "base64"` |
| a message, or an argument `body`, that is no JSON string | `BODY is "text", and the message is an object`: a dead letter at once for a sink, an error that `catch` takes for a service; nothing leaves |
| a base64 that is none | `BODY is "base64", and the message is no base64: …` |
| a byte that an encoding does not have | `decode: windows-1252 has no byte 0x81, here byte 2 of those that the base64 holds` |
| a character that an encoding cannot write | `encode: iso-8859-1 cannot write "€" (U+20AC), character 2 of the text` |
| a text answer that is no text | `respond: a text/csv answer is a text, and the value is a document of 1 field` |
| a text answer under a `charset` that is not UTF-8 | the run fails: send the bytes, with `base64: true` |
| the third part of `respond` outside an `api` flow | the file does not load |

The encodings are `utf-8`, `us-ascii`, `iso-8859-1`, `iso-8859-15`,
`windows-1252`, `utf-16le`, `utf-16be` and `utf-16`, which is read by its byte
order mark. The base64 is the standard one, with its padding and no white space.
