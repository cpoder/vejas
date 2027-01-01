# Texts that are not JSON

A system sends a CSV file in windows-1252, another answers in XML, a third
takes a file as it is and reads no JSON. A flow reads what they send and writes
what they take. Nothing is guessed: the flow or the declaration says the
encoding and the content type, and what cannot be sent as said is refused.

A CSV is read and written by its columns, with `read_csv` and `write_csv`
([below](#reading-a-csv)). There is no function that reads an XML by its
structure: a flow works on the text, with `split`, `slice` and `replace`.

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

`split` does not read quotes. Read a CSV with `read_csv`, which does.

## Reading a CSV

A file comes in with a line of names, then a line for each row. `read_csv` takes
the text and a model: the columns that the flow wants, each with its kind. Write
the model in an UPPERCASE constant, so the file's shape stands in one place.

```json
{"unreadable": {"error": "not JSON", "text": "ref;qty;price;place;note\r\nA-1;4;12,50;\"Hall 2; bay 7\";ok\r\n\r\nB-2;;3,00;;late\r\n", "base64": null}}
```

```vjs
# flow: read_stock_file
source "vx.files.stock"

LINE = {ref: "string", qty: "integer", price: "string", place: "string"}

bytes = unreadable.base64 ?? base64(unreadable.text)
text = decode(bytes, "windows-1252")

for row in read_csv(text, LINE, {separator: ";"}):
  price = num(replace(row.price, ",", "."))
  emit "vx.stock.counted", {ref: row.ref, qty: row.qty, price: price, place: row.place}
end
```

```text
emit vx.stock.counted {"place":"Hall 2; bay 7","price":12.5,"qty":4,"ref":"A-1"}
emit vx.stock.counted {"place":"","price":3,"qty":null,"ref":"B-2"}
```

Without a model, `read_csv(text)` takes every column, and every value is a text.

- **Kinds.** A column is `"string"`, `"number"`, `"integer"` (no decimal part)
  or `"boolean"` (`true` or `false`, in any case). An empty cell is `""` for a
  string and null for the other kinds.
- **Separator.** It is a comma unless you say another one, as in
  `{separator: ";"}` or `{separator: "\t"}`. It is never guessed. The options come
  after a model, so they need one.
- **No line of names.** With `{header: false}` the first line is a row, and the
  columns are those of the model, in its order.
- **A number written with a comma** (`12,50`) is no number. Read it as a string
  and `replace` the comma, as above.
- **Lines.** A line ends with `\n` or `\r\n`. An empty line is no row. Between
  double quotes a separator or a line break belongs to the field, and a doubled
  quote is one quote. A carriage return that stands alone is refused:
  `replace(text, "\r", "\n")` makes such a file readable.
- **Other columns.** A column that the model does not name is left out, like
  `note` above. A column that the model names must be in the file.

## Writing a CSV

`write_csv` takes a list of rows and a model. It gives the line of names, then a
line for each row, with the columns in the order of the model.

```json
{"orders": [{"id": "A-1", "customer": "Éléonore", "total": 12, "paid": true}, {"id": "A-2", "customer": "Zoë; \"Évry\"", "total": 1240.5}]}
```

```vjs
# flow: send_orders_csv
source "vx.shop.exports"

ROW = {id: "string", customer: "string", total: "number", paid: "boolean"}

emit "vx.erp.orders_csv", write_csv(orders, ROW, {separator: ";"})
```

```text
emit vx.erp.orders_csv "id;customer;total;paid\r\nA-1;Éléonore;12;true\r\nA-2;\"Zoë; \"\"Évry\"\"\";1240.5;\r\n"
```

The result is a text, and it leaves as any other text does. A sink with
`BODY = "text"` posts it under the `Content-Type` of its `HEADERS`, and an `api`
flow answers it with `respond 200, text, {type: "text/csv"}`. For another
encoding, give the text to `encode` and send the base64 with `BODY = "base64"`,
as [above](#writing-bytes-in-an-encoding).

A null or a missing value is an empty field. `write_csv` refuses a key of a row
that the model does not have, since a misspelled name would leave its column
empty. It also refuses a value that its column would not read back, such as the
text `12,50` in a `"number"` column.

A field that begins with `=`, `+`, `-` or `@` is a formula for a spreadsheet.
`write_csv` writes the text as it is. When a text comes from outside, do not put
it at the start of a field that a person opens in a spreadsheet.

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
| a line of a CSV with more or fewer fields than the first | `read_csv: line 2 has 3 fields, and line 1 has 2` |
| the same with `header: false` | `read_csv: line 1 has 3 fields, and the model has 2 columns` |
| a quote left open | `read_csv: line 2: a quote is opened and never closed` |
| a text after a closing quote | `read_csv: line 2: a text follows a closing quote (a quote in a field is written twice)` |
| a carriage return that stands alone | `read_csv: line 1: a carriage return stands alone: a line ends with \n or \r\n (replace(text, "\r", "\n") makes it so)` |
| a column of the model that the file does not have | ``read_csv: line 1: there is no column `qty`: the first line has `id`, `count` `` |
| a column of the file that comes twice, and that is read | ``read_csv: line 1: the column `id` comes twice`` |
| a cell that is not of its kind | ``read_csv: line 2, column `qty`: "12,50" is not a number`` |
| another separator than the one that the file has, when none is said | ``read_csv: the first line is one column, `id;qty`: read_csv(text, MODEL, {separator: ";"})`` |
| a key of a row that the model does not have | ``write_csv: row 1 has `amuont`, and the model does not`` |
| a value that its column would not read back | ``write_csv: row 1, column `qty`: "12,50" is not a number`` |
| a row that is no document | `write_csv: row 1 is a text of 1 character, not a document` |
| a model or options that are not written in the flow, a kind that is none, a model that holds a document or a list | the file does not load, and the error says which |

An error of a run also begins with the line of the flow, such as `line 7: `.

The encodings are `utf-8`, `us-ascii`, `iso-8859-1`, `iso-8859-15`,
`windows-1252`, `utf-16le`, `utf-16be` and `utf-16`, which is read by its byte
order mark. The base64 is the standard one, with its padding and no white space.
