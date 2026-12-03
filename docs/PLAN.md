# Plan

Core Raft first. Transport, storage, messages and clients are kept and changed incrementally.
The Raft logic (election and replication) is rebuilt as a deterministic core, `RaftNode`,
next to the existing code, and the server switches to it in one step (7d).
See [design/raft-node.md](design/raft-node.md).

Every step: written, reviewed, tests run, committed, and CI passes before the next one starts.

## Core Raft
| Step | What | Status |
|---|---|---|
| 1 | Build with Gradle (project-local wrapper) | Done |
| 2 | Test foundation: free ports, wait helpers, separate cluster tests | Done |
| 3 | Transport on blocking sockets and virtual threads; remove NIO | Done |
| 4 | Fixed, configured cluster membership | Done |
| 5 | Persistence: term, vote and log written to disk before replying, and loaded on startup | Done |
| CI | GitHub Actions on push to main and on pull requests: unit tests and cluster tests | Done |
| 6a | Core skeleton (`RaftNode`, `RaftState`, `MessageSender`, roles); RequestVote receiver rules and the higher-term rule | Done |
| 6b | Election: timer ticks, randomised timeout, Candidate, Leader heartbeats; section 6 rule against disruptive candidates | Done |
| 6c | Simulator: simulated network and time from a seed; checks one leader per term, and a leader after healing | Next |
| 7a | Follower replication: consistency check, truncating conflicts, commit index | |
| 7b | Leader replication: `Progress` (nextIndex, matchIndex), client requests, the commit rule | |
| 7c | Simulator: log safety checks, crash at a random save | |
| 7d | Switch the server to `RaftNode`; remove the old role threads and handler logic | |
| 8 | Applying entries to a state machine; client acknowledgements after commit | |
| 9 | Fault tests on real servers: crashes, restarts, partitions | |
| 10 | Modern Java cleanup; fix message decoding (`readFully`, charset) | |

Steps 6a to 7c add new code beside the existing server, which keeps running unchanged until 7d.

## After core Raft
- Snapshots and log compaction (section 7 of the paper)
- Membership changes
- Exactly-once writes and linearizable reads
- Configuration file (YAML) for the port, cluster members, data directory and timeouts, so servers
  do not need long command lines

## Hardening
- Linearizability checking of client histories
- Longer simulator runs and more fault types
