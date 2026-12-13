<p align="center">
  <img src="./misc/logo.png" alt="Rusty Raft" width="400">
</p>

# RustyRaft

RustyRaft is an implementation of the Raft consensus algorithm, built and
tested with crash, partition, restart, and fault-injection scenarios.

## Development

Run the unit and integration tests:

```sh
cargo test
```

For the local fault-injection cluster and usage details, see
[Developer documentation](docs/development.md).

## References

- [Raft: In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- [Author's Raft notes](https://github.com/souraavv/whitepapers-and-books/blob/main/whitepapers/raft.md)
