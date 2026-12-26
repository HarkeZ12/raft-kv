# raft-kv

A distributed key-value store built from scratch on the Raft consensus algorithm, in Go with only the standard library.

Built step by step to learn how systems like etcd and Consul keep data consistent when machines crash.

## Status

- [x] Phase 1: leader election (terms, RequestVote, heartbeats)
- [x] Phase 2: log replication, commit on a majority, persistence to disk
- [x] Phase 3: key-value store on top of the log, HTTP API, client that finds the leader
- [x] Phase 4: run across two machines on a home network (laptop + desktop running WSL2)

## Run it

Start three nodes, each in its own terminal:

```bash
go run ./cmd/node -id 1
go run ./cmd/node -id 2
go run ./cmd/node -id 3
```

Then use the client from a fourth one:

```bash
go run ./cmd/kv set color blue
go run ./cmd/kv get color
go run ./cmd/kv del color
go run ./cmd/kv status        # role, term, log and commit position of every node
```

The client can talk to any node: followers redirect it to the leader, and when a node is down it tries the others. Every node also serves plain HTTP, so `curl -L localhost:8001/kv/color` works too (`PUT` with the value as the body, `DELETE` to remove).

Try killing the leader with Ctrl+C while using the client: after a short pause for the election, the data is still there and writes keep working. Start the node again and it catches up. Each node keeps its term, vote and log in `data/node-<id>.json`; delete `data/` to start from scratch.

Timing is slowed down (heartbeat 500 ms, election timeout 1.5-3 s) so the node logs are readable.

## Across machines

Every node takes the full cluster layout, so the same flags work on every machine. Example with two nodes on a laptop (192.168.1.10) and one on a desktop (192.168.1.20):

```bash
P="-peers 1=192.168.1.10:9001,2=192.168.1.10:9002,3=192.168.1.20:9003 \
   -api 1=192.168.1.10:8001,2=192.168.1.10:8002,3=192.168.1.20:8003"
go run ./cmd/node -id 1 $P      # laptop
go run ./cmd/node -id 2 $P      # laptop
go run ./cmd/node -id 3 $P      # desktop
go run ./cmd/kv -nodes 192.168.1.10:8001,192.168.1.10:8002,192.168.1.20:8003 status
```

Go builds static binaries, so the desktop does not even need Go: `CGO_ENABLED=0 go build ./cmd/node` and copy the file over.

With only two machines, one of them hosts two of the three nodes. Turn off the desktop and the laptop still has a majority, so the cluster keeps working. Turn off the laptop and the desktop's single node can never win an election: the data is safe but the cluster stops until a majority is back. Real deployments spread nodes across independent machines, racks or data centres for exactly this reason.

If the desktop runs WSL2 with mirrored networking, Windows blocks inbound connections to WSL by default; add a Hyper-V firewall rule for the ports (`New-NetFirewallHyperVRule`). While only one direction worked, the desktop node never heard the leader's heartbeats, kept starting elections with ever higher terms and forced the healthy leader to step down again and again. That is the "disruptive server" problem that Raft's PreVote extension solves.

## How it fits together

- `raft/` is the consensus layer: it only knows about an ordered log of opaque commands.
- `kv/` is the state machine: a map that changes only when Raft hands it a committed command. Every node applies the same commands in the same order, so every node holds the same map.
- Reads go through the log as well. A leader that was cut off from the others does not know it has been replaced, and answering from its local map could return stale data. Committing the read proves it is still the leader. Real systems get the same guarantee more cheaply (Raft's ReadIndex) without writing reads to the log.

## Tests

```bash
go test -race ./...
```

They start real nodes on localhost, crash and restart them, and check that there is never more than one leader per term, that committed commands reach every node in the same order, that an entry that never reached a majority is thrown away, and that the key-value API keeps working through leader crashes and full restarts.
