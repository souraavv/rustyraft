# Development

## Prerequisites

RustyRaft requires a stable Rust toolchain and Python 3 for the real-cluster
simulation.

Run all Rust tests from the repository root:

```sh
cargo test
```

## Real cluster simulation

The simulation builds `rustyraft`, starts local node processes, exercises
elections and replication, injects failures, and checks leader safety.

Run a supported cluster size:

```sh
python3 tests/real-simulation/rustyraft.py --nodes 3
```

Supported sizes are `3`, `5`, `7`, and `15`. The script builds the binary
and uses isolated temporary data, but it prints the node log directory on
exit for inspection.

The process must have the cluster's fixed ports available. A node count of
`N` uses Raft ports `7001` through `7000 + N` and HTTP ports `3001` through
`3000 + N`.

## Run nodes manually

The binary takes a node ID and cluster size:

```sh
cargo run --bin rustyraft -- <node-id> <node-count>
```

For a three-node cluster, start each process in a separate terminal:

```sh
cargo run --bin rustyraft -- 1 3
cargo run --bin rustyraft -- 2 3
cargo run --bin rustyraft -- 3 3
```

Each node uses `./data/node<N>` for file storage. Its Raft endpoint listens
on `127.0.0.1:7000 + N`, and its HTTP API listens on
`127.0.0.1:3000 + N`.

The HTTP API exposes:

- `GET /leader` - the currently known leader
- `POST /commands` - submit a command
- `GET /commands/{request_id}` - read command status
