# Texts that are not JSON

A system sends a CSV file in windows-1252, another answers in XML, a third
takes a file as it is and reads no JSON. A flow reads what they send and writes
what they take. Nothing is guessed: the flow or the declaration says the
encoding and the content type, and what cannot be sent as said is refused.

A CSV is read and written by its columns, with `read_csv` and `write_csv`
([below](#reading-a-csv)). An XML is read and written by a model of it, with
`read_xml` and `write_xml` ([below](#reading-an-xml)).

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
- **No row.** An empty text, which has no line of names either, and a null give
  `[]`.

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

A null or a missing value is an empty field, and a null list is one without
rows, as in a `for`. `write_csv` refuses a key of a row that the model does not
have, since a misspelled name would leave its column empty. It also refuses a
value that its column would not read back, such as the text `12,50` in a
`"number"` column. A number without decimals is written without a point in an
`"integer"` column: `12.0` is `12`.

A field that begins with `=`, `+`, `-` or `@` is a formula for a spreadsheet.
`write_csv` writes the text as it is. When a text comes from outside, do not put
it at the start of a field that a person opens in a spreadsheet.

## Signing a request

A partner checks a request by a signature of its body. The flow makes the text
that is sent, signs that very text with a key from `secret()`, and sets the
signature as a header of the message.

```json
{"id": "A-1", "total": 12.5}
```

```vjs
# flow: sign_order
source "vx.shop.signed"

body = str({order: id, total: total})
signature = hmac(body, secret("partner/signing-key"), "sha256")

emit "vx.partner.orders", body, {headers: {"X-Signature": signature}}
```

```text
emit vx.partner.orders "{\"order\":\"A-1\",\"total\":12.5}" {"headers":{"X-Signature":"27c76db6c8890e1e6e2fff37cea78fc0006c474a428d45d5f04bad4cf52baeba"}}
```

The sink posts the characters of that text, so the partner computes the same
signature from what it receives:

```vjs
# connector: partner_out
driver "http-out"
URL = "https://erp.example/signed"
SUBJECT = "vx.partner.orders"
HEADERS = {"Content-Type": "application/json"}
FORWARD_HEADERS = "X-Signature"
BODY = "text"
```

The name of that header reads as a credential's, so the sink sends it only
because `FORWARD_HEADERS` names it.

What is printed above was made with the key `k3y-of-the-example`. A run that is
only shown, such as a preview, signs with the name of the secret in place of its
value, so its signature is another one.

The bytes that a partner signs or digests are those of a text in UTF-8.
`{from: "base64"}` takes the bytes that a base64 holds, and `{key: "base64"}` a
key that is given as base64. `uuid(envelope.id)` is an id that the same message
gets again when it comes back; there is no random one, which would differ then.

## Reading an XML

A shop sends an order as an XML. `read_xml` takes the text and a model: the
parts of the document that the flow wants, each with its kind. As for a CSV,
write the model in an UPPERCASE constant.

```json
{"unreadable": {"error": "not JSON", "text": "<?xml version=\"1.0\"?>\n<po:order xmlns:po=\"urn:example:orders\" id=\"A-1\">\n  <customer>Éléonore</customer>\n  <line><sku>TEA-250</sku><qty>2</qty><price currency=\"EUR\">4.50</price></line>\n  <line><sku>CUP-1</sku><qty>6</qty><price currency=\"EUR\">3.20</price></line>\n</po:order>\n", "base64": null}}
```

```vjs
# flow: read_order_file
source "vx.files.orders"

ORDER = {order: {
  "@id": "string",
  customer: "string",
  note: "string",
  line: [{sku: "string", qty: "integer", price: {"@currency": "string", "#text": "number"}}]
}}

bytes = unreadable.base64 ?? base64(unreadable.text)
order = read_xml(decode(bytes, "utf-8"), ORDER).order

for line in order.line:
  price = line.price
  emit "vx.erp.order_line", {order: order["@id"], customer: order.customer, sku: line.sku, qty: line.qty, price: price["#text"], currency: price["@currency"]}
end
emit "vx.erp.order", {id: order["@id"], note: order.note, lines: len(order.line)}
```

```text
emit vx.erp.order_line {"currency":"EUR","customer":"Éléonore","order":"A-1","price":4.5,"qty":2,"sku":"TEA-250"}
emit vx.erp.order_line {"currency":"EUR","customer":"Éléonore","order":"A-1","price":3.2,"qty":6,"sku":"CUP-1"}
emit vx.erp.order {"id":"A-1","lines":2,"note":null}
```

- **Keys.** A key is the name of an element. `"@id"` is an attribute, and
  `"#text"` the element's own text, for one that has attributes or elements
  beside it, like `price` above. `line: [{…}]` is what can come several times.
- **Kinds.** They are those of a CSV: `"string"`, `"number"`, `"integer"` and
  `"boolean"`, which is also `1` or `0` here. An element that is there and empty
  is `""` for a string and null for the other kinds.
- **What is missing.** A part that the document does not have is null, and a
  list without items is `[]`. What the model does not name is passed over, and
  must be XML all the same.
- **Namespaces.** A name without a prefix is taken whatever its namespace, as
  `order` takes `po:order` above. To ask for one namespace, say its address:
  `"s:Envelope"` with `"@xmlns:s": "http://…"` in the same element or one above
  is that element of that address, whatever prefix the sender chose. Of the
  attributes `id` and `s:id` of one element, `"@id"` is the first.
- **Nil.** An element with `xsi:nil="true"` is null.
- **Several roots.** When a document can be one of several, the model says them
  all, as in `{order: {…}, error: {…}}`: the ones that it is not are null.
- **Encoding.** `read_xml` takes a text, so `decode` reads the bytes first. The
  encoding that `<?xml … ?>` names is passed over.

## Writing an XML

The same model writes. `write_xml` takes a document and a model, and gives the
text, with the elements in the order of the model.

```json
{"id": "A-1", "customer": "Éléonore & Zoë", "items": [{"sku": "TEA-250", "qty": 2, "price": 4.5}, {"sku": "CUP-1", "qty": 6, "price": 3.2}]}
```

```vjs
# flow: send_order_xml
source "vx.shop.checkouts"

ORDER = {order: {
  "@xmlns": "urn:example:orders",
  "@id": "string",
  customer: "string",
  note: "string",
  line: [{sku: "string", qty: "integer", price: {"@currency": "string", "#text": "number"}}]
}}

lines = []
for item in items:
  lines = lines + [{sku: item.sku, qty: item.qty, price: {"@currency": "EUR", "#text": item.price}}]
end
xml = write_xml({order: {"@id": id, customer: customer, note: note, line: lines}}, ORDER)

emit "vx.erp.order_xml", xml

latin = replace(xml, "<?xml version=\"1.0\" encoding=\"UTF-8\"", "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"")
emit "vx.bank.order_xml", encode(latin, "iso-8859-1")
```

```text
emit vx.erp.order_xml "<?xml version=\"1.0\" encoding=\"UTF-8\"?><order xmlns=\"urn:example:orders\" id=\"A-1\"><customer>Éléonore &amp; Zoë</customer><line><sku>TEA-250</sku><qty>2</qty><price currency=\"EUR\">4.5</price></line><line><sku>CUP-1</sku><qty>6</qty><price currency=\"EUR\">3.2</price></line></order>"
emit vx.bank.order_xml "PD94bWwgdmVyc2lvbj0iMS4wIiBlbmNvZGluZz0iSVNPLTg4NTktMSI/PjxvcmRlciB4bWxucz0idXJuOmV4YW1wbGU6b3JkZXJzIiBpZD0iQS0xIj48Y3VzdG9tZXI+yWzpb25vcmUgJmFtcDsgWm/rPC9jdXN0b21lcj48bGluZT48c2t1PlRFQS0yNTA8L3NrdT48cXR5PjI8L3F0eT48cHJpY2UgY3VycmVuY3k9IkVVUiI+NC41PC9wcmljZT48L2xpbmU+PGxpbmU+PHNrdT5DVVAtMTwvc2t1PjxxdHk+NjwvcXR5PjxwcmljZSBjdXJyZW5jeT0iRVVSIj4zLjI8L3ByaWNlPjwvbGluZT48L29yZGVyPg=="
```

A null or a missing part is left out, its element too, and so is a null in a
list: `note` above is nowhere. `"@xmlns"` and `"@xmlns:…"` are the only keys of
a model that hold a value, the address of a namespace, and `write_xml` writes it
on the element.

The text says UTF-8. For another encoding, change what it says before `encode`,
as the second emit does, and post it with `BODY = "base64"`, as
[below](#writing-bytes-in-an-encoding). `replace` changes every place where it
finds a text: give it the one that begins with `<?xml`, which stands nowhere
else, since a `<` in a value is written `&lt;`.

`write_xml` refuses what would be lost or read back otherwise: a key that the
model does not have, a value that its kind would not read back, a list where the
model says one element, and one element where it says a list.

## A model from a sample

`vejas-runtime model <file>` reads a sample, an XML or a CSV, and prints its
model, to paste into a flow. The sample stays on your machine. With `stock.csv`:

```
id;name;amount
1;Ada;9,50
2;Bo;3
```

```
$ vejas-runtime model stock.csv
MODEL = {
  id: "string",
  name: "string",
  amount: "string"
}
Every kind is "string": change it to "number", "integer" or "boolean" where the value is one.
Read it with: read_csv(text, MODEL, {separator: ";"})
```

The model is on the standard output, and what to look at in it on the standard
error. A sample cannot tell every list: for an XML, the command names each
element that came once, and you write `[ … ]` around what can come again. The
encoding is the one that an XML says, else UTF-8, or the one that you name with
`--charset`.

Before it prints a model, the command reads the sample with it, as a flow does.
It refuses a sample that no model can hold, and says why: an XML where one name
stands for two namespaces, for example.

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

INVOICE = {invoice: {customer: "string"}}
ROW = {id: "string", customer: "string"}

o = invoke get_invoice(id: id)
customer = read_xml(o.body, INVOICE).invoice.customer

rows = [{id: id, customer: customer}]
respond 200, write_csv(rows, ROW, {separator: ";"}), {type: "text/csv"}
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
| a text that is no XML | ``read_xml: line 1: </`custome`> closes `customer` `` |
| a `&` that begins no reference | ``read_xml: line 1: `&` alone: in a text it is written `&amp;` `` |
| an attribute written twice | ``read_xml: line 1: the attribute `id` is written twice`` |
| a document type (`<!DOCTYPE`) | `read_xml: line 1: a document type is not read` |
| a root that the model does not have | ``read_xml: line 1: the root is `invoice`, and the model holds `order` `` |
| an element that comes twice, where the model says one | ``read_xml: line 3, `order.customer`: it comes twice, and the model holds it once: write customer: [ … ]`` |
| a value that is not of its kind | ``read_xml: line 2, `order.line.qty`: "2,5" is not a whole number`` |
| a key that the model does not have | ``write_xml: `order.line`, item 2, has `skuu`, and the model does not`` |
| a list where the model says one element | ``write_xml: `order.customer` is no list in the model, and this is one: write customer: [ … ]`` |
| a model or options that are not written in the flow, a kind that is none, a model of a CSV that holds a document or a list, a model of an XML with a name that XML does not have or a prefix that no key declares | the file does not load, and the error says which |

An error of a run also begins with the line of the flow, such as `line 7: `. The
line that `read_xml` and `read_csv` name is the line of the text that they read.
An error quotes a value only where it reads as an amount or a date, and not
always then. Otherwise it says its length, as
`a text of 3 characters is not a number`.

For an XML there is no XSD, no XPath and no XSLT. The order between elements of
different names is not kept: each name has its key in the model.

The encodings are `utf-8`, `us-ascii`, `iso-8859-1`, `iso-8859-15`,
`windows-1252`, `utf-16le`, `utf-16be` and `utf-16`, which is read by its byte
order mark. The base64 is the standard one, with its padding and no white space.
