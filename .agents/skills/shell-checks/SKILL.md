---
name: shell-checks
description: Check a change to the bus, its command or a session from a shell, as its user would, on a private bus file. Use before you call such a change done.
---

# Checking from a shell

A change to the bus or its command is checked as its user would check it: with the command, from
a shell, on a private bus file. Build it with `scripts/dev-shell cargo build -p herdr-bus-cli`, then point every
command at a file of a temporary folder, never the user's:

```sh
export HERDR_BUS_DB="$(mktemp -d)/bus.db"
b=target/debug/herdr-bus
```

The checks the user runs, each with what it must show. Run each check whose commands the change
can affect:

1. A round trip: `$b declare out`, `$b connect c out`, then `echo '{"n":1}' | $b publish out
   --type t --json` prints its seq and id, `$b pull c --json` shows it with `"output":"out"`,
   `$b ack <connection> <seq>`, and the next pull prints `[]`. `$b connections` shows the
   consumer as `c@<the id $b id prints>`, and `$b pull "c@$($b id)"` reads the same.
2. A tap: `$b connect hook '*'`, then declare another output and publish on both: `$b pull
   hook` shows both messages, each with its output, and acking one there leaves the other
   connections' pulls as they were.
3. A crash: a consumer that pulls and is killed before its ack,
   `bash -c "$b pull c; kill -9 \$\$"`: the next pull shows the message again; once acked, it
   never comes back.
4. Two programs at once: two background loops of `publish` with the same ids (`--id`, UUIDs
   made once beforehand, such as with `uuidgen`), and a loop of `pull --json` and `ack` of its
   last delivery, until the publishers are done and a pull is empty. Every id arrives once:
   `sort | uniq -d` of the pulled ids prints nothing, and their count is the number of ids.
5. An app that takes the crates by git: a new crate in a temporary folder whose `Cargo.toml`
   takes `herdr-bus` and `herdr-words` by `git` (a `file://` URL and the change's bookmark
   before it is pushed), and `rusqlite` 0.38 `bundled` as herdr-bowtie does, builds and runs
   a round trip with `cargo run`, and builds no `clap`. Cargo's own git cannot open a
   clone with `extensions.relativeworktrees` set, as `git worktree add` with relative paths
   sets it: fetch with `CARGO_NET_GIT_FETCH_WITH_CLI=true`.
6. A session: `$b serve c` in a terminal prints `{"ready":{}}`, then `{"notify":{}}` once `c`
   has messages; typing `{"get_messages":{"limit":10}}` prints them, and an `{"ack":…}` of one
   prints `{"acked":…}`. A publish from another shell prints one notify, however many follow
   before the next `get_messages`. `$b serve c@box` exits 1 before `ready`. The same through
   `ssh localhost`, with the full name `c@<this bus's id>`.
7. Two machines on one output: `$b connect c out` and `$b connect "c@<another UUID>" out`
   make two connections, with cursors of their own: acking on one leaves the other's pull as
   it was.
8. An app that embeds the command: a new crate in a temporary folder that takes `herdr-bus-cli`
   by `git`, as in check 5, and whose `main` calls `herdr_bus_cli::run(std::env::args_os())`
   when the file name of its `argv[0]` is `herdr-bus`. Through a link of that name, each of
   `--help`, `--version`, a round trip with `--json` and without, a usage error with
   `--json` and without, and `serve`, prints what `$b` prints, on the same stream, and exits
   with the same code. Run the same script of commands with each, on a bus file of its own,
   ids and times masked with `sed`, and `diff` the outputs.
9. A deletion: `$b delete out` prints the connections it removed; `$b outputs` no longer
   shows it, `$b publish out …` fails, a tap still pulls its messages, and `$b declare out`
   brings it back, with its messages and without its connections.

10. Ask and answer: `$b declare asks` and `$b connect answerer asks`, then `$b request asks
    --type t --timeout 10s --data '{}'` blocks in one terminal. In another, `$b pull answerer
    --json` shows it with `"request": {"deadline": …, "taken": false, "replied": false}`; `$b
    take <seq>` prints `taken`, and `$b reply <seq> --data '{"ok":true}'` makes the first
    terminal print `{"ok":true}` and exit 0. The same `--id` asked again prints it at once, a
    second `reply` leaves it, and `take` prints `replied`.
11. Nobody answers: `$b request asks --type t --timeout 2s --data '{}'` with no consumer exits
    2 after two seconds and says `not taken` on stderr; `$b take <seq>` then prints `expired`,
    and `$b reply <seq>` fails. A request taken and never replied exits 2 and says `taken`. A
    consumer killed after its `take` and before its `ack` pulls the request again, marked
    `"taken": true`, and `take` prints `taken_before`.
12. A session asks and answers: in `$b serve asker`, typed `{"request": {"output": "asks",
    "message": {"type": "t", "data": 1}, "timeout_ms": 60000}}` lines, three of them, each get
    `requested` at once; `take` and `reply` lines in `$b serve answerer`, in any order, bring
    each `reply` line to the asker's session as it is given, naming its request by `to`, while
    a `get_messages` there is still answered. A `publish` line puts a message on the bus. A
    `timeout_ms` of 0 brings `timeout` with `"taken": false`. The same through `ssh localhost`.
13. A prune: run `$b prune --older-than 0s` between the steps of checks 1, 2, 3 and 10:
    every message not yet acknowledged is still pulled, and a request waiting for its reply
    stays. With a connection left behind, `--dry-run` and the real run both name it, with its
    count. Large messages acknowledged and pruned leave `messages` without them and the file
    on disk smaller; publish, ack and prune ten times over leave its size as it was. Check 4
    with a loop of prunes beside it, each publisher with ids of its own, since a prune lets an
    id it deleted be published again: every id arrives once, and no command fails with
    "database is locked". A file made by the fixed point's binary, pruned, still opens with
    that binary.
14. An older bus file: a file made by the fixed point's binary (`cargo install … --rev <fixed
    point>`, as below), with messages, opens with the change's binary, which migrates it, and
    keeps its messages.

A change that must leave the command's output as it was runs that script with a binary of the
fixed point too (`cargo install --git file://… --rev <fixed point> --root <folder>
herdr-bus-cli`), and `diff`s it with the change's.
