# raft-kv

A distributed key-value store built from scratch on the Raft consensus algorithm, in Go with only the standard library.

Built step by step to learn how systems like etcd and Consul keep data consistent when machines crash.

## Status

- [x] Phase 1: leader election (terms, RequestVote, heartbeats)
- [x] Phase 2: log replication, commit on a majority, persistence to disk
- [ ] Phase 3: key-value API (`SET` / `GET`) and a client
- [ ] Phase 4: run across two machines on a home network

## Run it

Three terminals:

```bash
go run ./cmd/node -id 1
go run ./cmd/node -id 2
go run ./cmd/node -id 3
```

One node becomes leader. Type a command in the leader's terminal (for example `SET name Harun`) and watch it get stored on the followers, committed once a majority has it, and applied on every node.

Kill a node with Ctrl+C and start it again: its term, vote and log are saved in `data/node-<id>.json`, and it catches up on whatever it missed. Kill the leader and the other two elect a new one within a few seconds. Delete `data/` to start from scratch.

Timing is slowed down (heartbeat 500 ms, election timeout 1.5-3 s) so the logs are readable.

## Tests

```bash
go test -race ./...
```

They start real nodes on localhost, crash and restart them, and check that there is never more than one leader per term, that committed commands reach every node in the same order, and that an entry that never reached a majority is thrown away.
