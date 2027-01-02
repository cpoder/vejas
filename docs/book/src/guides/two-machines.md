# A test machine and production

The same project runs on both. What differs, an address or a size, is in one
file for each environment.

## The two files

```
environments/test.json
environments/prod.json
flows/orders.vjs
services/erp.vjs
```

`environments/test.json`; `prod.json` has the same names:

```json
{"erp": {"url": "https://erp.test.example.com", "page": 50}}
```

A constant takes a value with `config`, by the names of the file with `/`
between them (here in `services/erp.vjs`):

```
driver "http-rpc"
URL = config("erp/url")
METHOD = "GET"
```

`config` gives an UPPERCASE constant, or a part of its table or list. A
credential is a [secret](../concepts/secrets.md).

## Which file a runtime reads

`VEJAS_ENVIRONMENT=prod` reads `environments/prod.json`. Unset, the runtime
reads `environments/default.json`. No file gives a value that another lacks.

A name without a value refuses the file that reads it, at its line:
`config("erp/url") has no value in environments/prod.json`. Its unit does not
start.

A platform that gives an address sets a variable, which wins over the file:
`VEJAS_CONFIG_ERP_URL` for `erp/url`.

The variables are laid over the file's document: `config("erp").url` and
`config("erp/url")` always agree, so `VEJAS_CONFIG_ERP_URL` is also in
`config("erp")`, and `VEJAS_CONFIG_ERP`, a JSON document in place of `erp`,
also gives `config("erp/url")`. Of two variables the one with the more precise
name wins. An empty or blank variable is none: the file's value stands.

## Before a deployment

[`check`](../reference/command-line.md#checking-a-workspace) reads the project
once for each file, without the variables of the shell:

```
$ vejas-runtime check .
flows/orders.vjs:2: in environments/test.json: config("erp/page") has no value
```

A name that only a variable gives needs a value in the files too: `check` does
not read the variables.

## On a running machine

Edit the file where the project is deployed, then `POST /reload`. The units
whose values changed start again, and a service takes them within a second. A
file that does not read leaves the values that run, and so does a `default.json`
that is no longer there: the log and the answer say why. A start without the
file starts without its values.

At the start, and at a reload when this changes, the log names the variables
that no file reads, without their values:
`environment prod: no file reads VEJAS_CONFIG_ERP_ULR`.

The [panel](../getting-started/panel.md) shows each value with its name and its
file. `GET /topology` and the metric `vejas_environment_info` say which
environment runs.
