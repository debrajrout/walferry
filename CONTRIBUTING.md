# Contributing to walferry

Read the [code of conduct](CODE_OF_CONDUCT.md) and the [governance model](GOVERNANCE.md). Small fixes can go
straight to a pull request. Discuss changes to the message format, delivery, saved positions or config keys in
an issue first. Report security problems [privately](SECURITY.md).

## Start contributing

- Ask setup questions in [Discussions](https://github.com/debrajrout/walferry/discussions).
- [Report a bug](https://github.com/debrajrout/walferry/issues/new?template=bug.yml) with a small reproduction.
- [Propose a feature](https://github.com/debrajrout/walferry/issues/new?template=feature.yml) with a real use case.

## Set up a checkout

You need these tools:

- **Rust**, installed with [rustup](https://rustup.rs). The exact version is in `rust-toolchain.toml`.
  rustup installs that version when you first run a cargo command in the repository.
- **Docker with Compose v2**, for the lab tests.
- **Python 3**, for the lab tests. Create a virtual environment (a private folder of Python packages) and
  install the lab's packages into it:

```sh
python3 -m venv .venv && .venv/bin/pip install -r lab/requirements.txt
```

Fork the repository, clone your fork and branch from `main`:

```sh
git switch -c fix/short-description
cargo test
docker build -t walferry:dev .
```

The lab tests run the `walferry:dev` image. Build it again after every code change.

### Lab numbers

Each lab runs in its own Docker project with its own ports. Set the `LAB` environment variable to a number from
0 to 9, for example `LAB=3 .venv/bin/python lab/check/edge.py`. Keep at most 3 labs running at once on a laptop.
Ports are `29092 + LAB` for Kafka and `28083 + LAB` for walferry in `crash.py`.

## Choose tests for your change

| Change | Run |
| --- | --- |
| Docs only | Nothing. Read the Markdown as it renders. |
| Any Rust change | `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` |
| Values or message format (`types.rs`, `event.rs`, `avro.rs`) | `docker build -t walferry:dev .`, then `.venv/bin/python lab/check/same.py` and `.venv/bin/python lab/check/same.py --avro` |
| Position, delivery, backfill, Kafka (`pipeline.rs`, `kafka.rs`, `state.rs`, `registry.rs`) | `.venv/bin/python lab/check/crash.py mix --servers --stops 10`, `.venv/bin/python lab/check/crash.py copy --how kill --stops 6`, `.venv/bin/python lab/check/crash.py fill --servers --stops 5`, and `.venv/bin/python lab/check/edge.py` |
| The checker itself (`lab/check`) | `.venv/bin/python -m unittest discover lab/check` |
| Speed | `lab/baseline/bench.py` on the same machine, before and after the change |

Each `crash.py` run prints one JSON line at the end. The run passed when it says so.
See [lab/check](lab/check/README.md) and [lab/baseline](lab/baseline/README.md) for details.

## Source map

Each file in `crates/walferry/src`:

- `main.rs`: the command line: `check`, `run` and `reset`.
- `config.rs`: the TOML configuration and its checks.
- `pipeline.rs`: one pipeline from Postgres to Kafka. Its top comment lists the rules.
- `pg.rs`: everything walferry asks Postgres over a normal connection.
- `pgoutput.rs`: decodes the `pgoutput` logical replication messages.
- `time.rs`: reads the dates, times and intervals that Postgres prints.
- `types.rs`: reads Postgres text values and writes them as Debezium's JSON.
- `json.rs`: writes JSON straight into a byte buffer.
- `event.rs`: builds Kafka messages with the shape of Debezium's Postgres connector.
- `avro.rs`: the same messages as Avro, with Debezium-style schemas.
- `registry.rs`: a client for Confluent's schema registry.
- `kafka.rs`: writes messages and progress to Kafka together.
- `state.rs`: what walferry remembers between runs.
- `status.rs`: what a pipeline is doing, for people and for monitoring.
- `http.rs`: health, status and metrics.
- `lib.rs`: the library root. It lists the modules.

## Rules a change must keep

- Postgres is told "done" only after Kafka has the rows and the saved position.
- After a restart, an unfinished transaction is sent again from its first change. Changes inside a
  transaction are never skipped.
- Nothing is skipped silently. A lost slot or an unreadable value stops the pipeline with a clear message.
- Backfill and streaming take turns in one task, so a copied row is never older than a change readers already have.
- Every bug fix comes with a test that failed before the fix.
- No `unwrap`, `expect`, `panic`, `todo`, `dbg!` or direct indexing outside tests. Clippy enforces this.
  No `unsafe` code.
- Do not copy code from projects under AGPL, BSL or other licenses that do not fit Apache-2.0.

## Review checklist

1. Reproduce the problem and add a regression test. Run `cargo fmt` on changed Rust files.
2. Run the tests in the table above for your change.
3. Update [docs/CONFIG.md](docs/CONFIG.md) and [CHANGELOG.md](CHANGELOG.md) when behavior or settings change.
4. Run `git diff --check` and read the staged files. Do not commit passwords, real rows, generated files or
   lab output. The `run/` folders are git-ignored.

Open a focused pull request. Say why the change is needed, how it works, what tests you ran and what risk is left.
Contributions are accepted under the [Apache License 2.0](LICENSE).
