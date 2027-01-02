# 0054 — A flow says the shape of a text

- Status: Proposed
- Date: 2027-01-01

## Context

What a flow receives and sends is JSON. Systems around it also exchange CSV,
XML, text in an encoding other than UTF-8, and files such as PDFs. A message
that is not JSON reaches a flow that reads `unreadable`, as a text or as the
base64 of its bytes. A flow also has to write such a body, to read an answer in
another encoding, and to answer a caller with another type than JSON.

Such a text does not say what it holds. The same bytes read as windows-1252 or
as ISO-8859-2 give two different names, and both look like text. One line of an
XML or a CSV can be a list of one or a single value. A runtime that guesses is
right on the author's sample and wrong on a later message, in silence.

## Decision

**A flow says the shape of a text that is not JSON. Nothing is guessed from the
bytes. What contradicts what was said fails the run, and says the line.**

A setting of a manifest is held to the same rule: a connector or a call that
cannot send what it was given as said refuses it, and nothing leaves.

### Built

1. **A body as it is.** `BODY`, a setting of `http-out` and of a service on
   `http-rpc`, is `"text"` (the characters of a JSON string, in UTF-8) or
   `"base64"` (the bytes that a JSON string holds). `HEADERS` then says the
   `Content-Type`. Without `BODY` the bytes are sent as before: the message of
   a sink, the argument `body` as JSON for a service. A text is not sent under
   a `charset` that is not UTF-8.

2. **Encodings.** `decode(base64, name)` gives the text that the bytes are, and
   `encode(text, name)` the base64 of the text's bytes, in `utf-8`,
   `us-ascii`, `iso-8859-1`, `iso-8859-15`, `windows-1252`, `utf-16le`,
   `utf-16be` and `utf-16`. A byte that the encoding does not have, and a
   character that it cannot write, fail the run and are named with their place.
   The answer of a service is JSON in UTF-8, or else is read by the charset that
   its `Content-Type` names; where the bytes are not UTF-8 and no such charset
   reads them, the answer also holds `base64`, the bytes.

3. **An answer with a type.** In an `api` flow,
   `respond status, value, {type: "text/csv"}` sends a text under that type,
   and `base64: true` sends the bytes that the value holds. With a JSON type
   the value is sent as JSON. What a flow writes in a page can come from a
   message, and the panel is on the same address: HTML and XML are sent with a
   `Content-Security-Policy: sandbox` that lets scripts run and keeps them from
   reading what the runtime serves.

4. **CSV.** `read_csv(text, model, options)` gives a row of the text as a
   document, and `write_csv(rows, model, options)` gives the text; `read_csv`
   without a model gives every column as a text. The reader is our own and
   strict: it has to say the line of what it refuses, a quote left open and a
   carriage return alone among them, which a lenient library would take and
   turn into wrong rows. It also refuses a line with another number of fields
   than the first, a column that the file lacks or names twice, a cell that is
   not of its kind, a file whose separator is no comma when the flow says none,
   and, as it writes, a key that the model does not have.

5. **XML.** `read_xml(text, model)` and `write_xml(value, model)`: XML 1.0 with
   its namespaces, by a reader of our own, strict. A library that we looked at
   takes texts that are no XML, an attribute written twice, a second root or `&`
   alone, and we would have had to refuse each one beside it. The reader
   refuses those and every other text that is no XML, a document type
   (`<!DOCTYPE`), and a document that contradicts the model; there is no XSD,
   no XSLT and no XPath.

6. **A model from a sample.** `vejas-runtime model <file>` prints the model of
   an XML or a CSV, which a person pastes into the flow: the names, their
   order, what came several times, the addresses of the namespaces. A sample
   does not tell the kind of a value, nor that an element which came once can
   come twice: each kind is `"string"` and those elements are named, for the
   author to decide. The command reads the sample with its model before it
   prints it, and refuses a sample that no model holds.

**One model, written in the flow, reads and writes.** A model is a document
literal that says what a text holds: the names, their order, what is a list,
and the kind of each value (`string`, `number`, `integer`, `boolean`), as
`API_REQUEST` does. The value read has the keys of the model, always: a missing
part is null, a list without items is empty. What is written has the model's
order, since a receiver checks it.

The model of a CSV holds columns only, and a column of the model that the file
lacks is refused. The model of an XML is a tree: `"@name"` is an attribute,
`"#text"` an element's own text, and `"@xmlns"` or `"@xmlns:…"` holds the
address of a namespace, so that a name counts by its address and not by the
prefix that the sender chose.

The shape of what a flow takes (ADR-0061) is the same literal with three
additions, `name?:` and the kinds `instant`, `day` and `any`, which the model
of a CSV or of an XML refuses.

## Consequences

- A wrong encoding or a file that changed its columns is a failed run with its
  reason, and a dead letter, where a guess would have sent wrong values on.
- The author writes more: the `Content-Type`, the encoding, the model.
- An XML is read only as far as a model says it: what it does not name is
  passed over, and the order between elements of different names is not kept.
- An encoding outside the list needs a new release.
- A body is a value of the run, so it fits a message: a file larger than that
  is not covered here.

## Alternatives considered

- **A field of a message that says its type.** The sender of an event would
  then decide how the receiving system is spoken to, and each flow on the way
  would have to keep the field. The declaration of the connector is where the
  system is described.
- **Sniffing the bytes.** Detection of an encoding or of a separator is a
  probability. It changes with the content, so two messages from one system can
  be read in two ways.
- **A library for encodings.** The eight encodings differ from Unicode's first
  256 characters in a small table. A library of all encodings adds size to the
  program for those that nothing here asks for.
