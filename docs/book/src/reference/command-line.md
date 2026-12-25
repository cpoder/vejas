# The command line

`vejas-runtime` with no argument starts the runtime, set by its
[environment](env-vars.md). With arguments it runs the one command they name,
and ends. No command starts a runtime or connects to the bus.

| Command | What it does |
|---|---|
| `check [<dir>]` | [Checks a whole workspace](#checking-a-workspace), `VEJAS_ROOT` or else the current folder when none is given. |
| `vjs-check <file>...` | Checks each VejasScript file: its text, the arguments of the systems it invokes, and what its emits set that a sink of its project would not send. Says `ok`, or the error. |
| `vpl-check <file>...` | Checks each detect as its unit loads it: `ok`, or the refusal. The engine's warnings come before the `ok`, on stderr. |
| `vjs-run <file> <input.json>` | Runs a flow once on an input and prints its emits, which are not sent. The systems it invokes are called for real, with their credentials. |
| `vjs-test [<dir>]` | Runs the golden cases of a folder, `tests/vjs` when none is given. |
| `secret-pattern` | Prints the pattern of the names whose values are masked. |
| `--version`, `-V`, `version` | Prints the version. |
| `--help`, `-h`, `help` | Prints the usage, with a line for each command. |

It ends with one of these statuses:

| Status | When |
|---|---|
| 0 | The command did what it says. |
| 1 | A file is refused or cannot be read, a run or a case failed, or the folder holds no case. |
| 2 | The command line was not understood: an unknown command or option, an argument missing, empty or one too many. A line on stderr says which, and the usage follows it. |

Given several files, `vjs-check` and `vpl-check` put the file's name before
each line they print. A file whose name begins with `-` is written `./-name`.

A project that lies in a folder named `packages` sets `VEJAS_ROOT` to its own
folder for `vjs-check`, `vjs-run` and `vjs-test`.

## Golden cases

A case is a `.json` file:

```json
{
  "flow": "flows/orders.vjs",
  "input": {"id": 7, "total": 120},
  "expect_emits": [{"subject": "vx.orders.large", "payload": {"id": 7}}]
}
```

- `input_file` names a JSON file, in place of `input`.
- `envelope` is what a flow that reads `envelope` is given.
- An emit that sets options lists them under `options`.
- `expect_error`, in place of `expect_emits`, is a part of the error the run
  ends with.

The paths are read from the current folder: run the command from the root of
the project. A case that is no JSON, names no `flow`, or has an `input_file`
that cannot be read fails under its own name, and the others run.
