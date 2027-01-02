# 0063 — Values that differ between machines come from one file an environment

- Status: Accepted
- Date: 2027-01-02

## Context

One project runs on a test machine and in production. Addresses and sizes
differ, and editing the files on each machine makes two projects.

## Decision

A constant takes a value of its machine with `config("erp/url")`, read from
`environments/<name>.json` under the root. `VEJAS_ENVIRONMENT` names the file,
`default` when unset. The variables of the process are laid over the file's
document, for a platform that gives an address: `VEJAS_CONFIG_ERP_URL` gives
`erp/url`, `VEJAS_CONFIG_ERP` the document `erp`. `config("erp").url` and
`config("erp/url")` agree, and the variable with the more precise name wins. A
list is one value. A variable of another kind than what it is laid over refuses
what it would change. An empty or blank variable is none. A variable under a
name that the document has not is read by that name alone, and a document read
whole has nothing of it. The log names a variable that no file reads.

**One environment is one file, with nothing under it.** No value of another
file stands behind the chosen one: a production that lacks a name would call
the address of the test machine, and nothing would say so.

**A constant alone.** `config` gives the value of an UPPERCASE constant or of a
part of it, so that every value of the machine is found at the head of a file
and shown with its name and its file.

**No secret.** A credential is a `secret()`: the files of the environments are
committed and shown.

**A name without a value refuses the file that reads it**, at its line, and
`check` reads the project under each environment. A file that cannot be read as
meant at a reload leaves the values that run, as does a `default.json` that
was read and is no longer there.

**An environment's file is changed where the project is deployed.** No proposal
takes it, and a cluster does not write it: each machine has its own.

## Consequences

- A value is written before the file that reads it.
- The units whose values changed start again at a reload.
- `/topology` and `vejas_environment_info{name,digest}` say which environment a
  machine runs and let an operator compare machines.
- VPL files read no `config`.

## Alternatives considered

Layers, a common file under the environment's, were left out for the reason
above; what is the same everywhere is a constant of the file that uses it.
Values as variables alone were left out: tables and lists do not fit them, and
nothing would say which are expected.

## Amendment, 2027-01-02: actions (ADR-0045)

An approval is bound to the values that the tool's files read with `config`,
as well as to their texts, and a run reads the values that were checked.
