# Design: a deterministic Raft core (RaftNode)

Status: proposal, for review before step 6.

## Goal

Put every Raft decision in one single-threaded class, `RaftNode`, that reaches sockets and disk
only through interfaces passed to it, and never reads the clock or starts threads. The server
drives it in production; a simulator drives it in tests.

## Layers

```
            other servers / clients
                    │  TCP
┌───────────────────▼──────────────────────────────────┐
│ Transport (unchanged)                                 │
│ TcpServer, TcpConnection, PeerClient                  │
├───────────────────┬──────────────────────────────────┤
│ Handlers          │ decode the frame, put an event    │
│ (reader threads)  │ on the driver's queue. No logic.  │
├───────────────────▼──────────────────────────────────┤
│ Driver (PeerServer, one thread)                       │
│ takes an event, calls the matching RaftNode method    │
├───────────────────┬──────────────────────────────────┤
│ RaftNode          │ handleRequestVote(...), ...,      │
│                   │ handleClientRequest, onTimerTick  │
│   └─ role: Follower | Candidate | Leader              │
│   RaftState (term, votedFor, commitIndex), RaftLog,   │
│   Progress per follower (leader only)                 │
├───────────────────┴──────────────────────────────────┤
│ Interfaces passed in: RaftStorage, MessageSender,     │
│ StateMachine (step 8)                                 │
└──────────────────────────────────────────────────────┘
```

## Threads

| Thread | Does |
|---|---|
| Reader, one per connection | decode a frame, `queue.put(event)` |
| Writer, one per connection | write queued frames (unchanged) |
| Ticker | `queue.put(TimerTick)` every 50 ms |
| Driver, one per server | the only thread that calls `RaftNode` |

Follower, Candidate and Leader no longer have threads.

## The RaftNode interface

Method names follow the paper: the two RPCs and their responses, client requests, and the timer.
Each method makes its Raft decisions and does its I/O through the interfaces it was given.

```java
public final class RaftNode {

    public RaftNode(ClusterConfig config,
                    RaftStorage storage,      // term, votedFor, log; file in production, memory in tests
                    MessageSender sender,     // to other members
                    Random random);           // election timeouts; a seed reproduces a test run

    // RequestVote RPC (section 5.2)
    public void handleRequestVote(Member from, RequestVoteMessage request);
    public void handleRequestVoteResponse(Member from, RequestVoteResponseMessage response);

    // AppendEntries RPC (sections 5.3, 5.5), also the heartbeat
    public void handleAppendEntries(Member from, AppendEntriesMessage request);
    public void handleAppendEntriesResponse(Member from, AppendEntriesResponse response);

    /** A client command to replicate. On the leader, appends it to the log as a new entry. */
    public ClientRequestResult handleClientRequest(byte[] command);

    /** One timer interval has passed. May fire the election timeout or send heartbeats. */
    public void onTimerTick();

    /** Role, term, leader, commitIndex, last log index. For status queries and tests. */
    public RaftStatus status();
}

public interface MessageSender {
    /** Queues the message for the member and returns at once. Dropped if not connected. */
    void send(Member to, Message message);
}

/**
 * Accepted: index is the new entry's log index. Not the leader: index is -1 and leader is
 * the server to redirect to, or null if none is known.
 */
public record ClientRequestResult(int index, Member leader) {}
```

The constructor loads the saved state from `storage`. Inside, each method first applies the
shared rule (a higher term makes any role a follower), then passes the call to the current role
object. RequestVote is the exception: the role decides whether to adopt the higher term, because
under section 6 a follower that has a current leader, or the leader itself, ignores the request
without updating its term. Follower grants votes; Candidate and Leader refuse.

**Save before send.** A method that changes term, vote or log calls `storage` before it calls
`sender`, so nothing is acknowledged that is not on disk. The simulator checks this (see Testing).

Batching, such as one disk flush for several entries, can be added later inside `RaftStorage` and
`MessageSender` implementations without changing the core.

## The driver loop

```java
while (running) {
    switch (queue.take()) {
        case TimerTick t -> node.onTimerTick();
        case PeerMessage(var from, RequestVoteMessage m)         -> node.handleRequestVote(from, m);
        case PeerMessage(var from, RequestVoteResponseMessage m) -> node.handleRequestVoteResponse(from, m);
        case PeerMessage(var from, AppendEntriesMessage m)       -> node.handleAppendEntries(from, m);
        case PeerMessage(var from, AppendEntriesResponse m)      -> node.handleAppendEntriesResponse(from, m);
        case ClientRequest r -> r.reply(node.handleClientRequest(r.command()));
    }
}
```

In production, `MessageSender` queues the frame on a connection to the member: the outbound
connection for a request, the connection the request came in on for a response (see Decisions).

## Flow 1: election (RequestVote)

S1's election timer expires; S2 votes.

```
S1 driver     TimerTick → node.onTimerTick()
S1 Follower     ticks since last heartbeat ≥ election timeout
                → role = Candidate; term 5; votedFor = S1
                storage.saveTermAndVote(5, S1)
                sender.send(S2, S3: RequestVote(term 5, lastIndex, lastTerm))

S2 reader     decode RequestVote → queue
S2 driver     node.handleRequestVote(S1, request)
S2 Follower     term 5 > 4 → term = 5, votedFor = null
                log check passes, votedFor null → votedFor = S1, reset election timer
                storage.saveTermAndVote(5, S1)
                sender.send(S1, RequestVoteResponse(term 5, granted))

S1 reader     decode response → queue
S1 driver     node.handleRequestVoteResponse(S2, response)
S1 Candidate    votes = 2 of 3, a majority → role = Leader
                sender.send(S2, S3: empty AppendEntries, the heartbeat)
```

## Flow 2: replication (AppendEntries)

```
Client        RaftClientAppendEntry(command) to S1, the leader
S1 driver     node.handleClientRequest(command)
S1 Leader       appends (term 5, command) to its log at index 7
                storage.append(entry 7)
                sender.send(each follower: AppendEntries(prev 6/term 5, entries [7], commit 6)),
                  starting at that follower's Progress.nextIndex
                returns accepted at 7 → driver replies to the client

S2 driver     node.handleAppendEntries(S1, request)
S2 Follower     term ok; reset election timer
                log has prev 6 with term 5? yes → append 7
                (no: reply false; on a conflict, storage.truncateFrom first)
                storage.append(entry 7)
                sender.send(S1, AppendEntriesResponse(success, match 7))    (fsync, then ack)

S1 driver     node.handleAppendEntriesResponse(S2, response)
S1 Leader       Progress[S2]: matchIndex = 7, nextIndex = 8
                index 7 stored on a majority (S1, S2), in term 5 → commitIndex = 7
                stateMachine.apply(entry 7); tell the client it is committed (step 8)
```

On `success = false`, the Leader lowers `Progress.nextIndex` for that follower and retries.
That fixes the stalled-follower known issue.

Heartbeats are the same message with no entries, sent by `Leader.onTimerTick()`.

## Flow 3: a higher term

Any role, on any message with a higher term: `term = T`, `votedFor = null`, `role = Follower`,
saved, then the message is handled. This is done once in `RaftNode`, before passing the call
to the role.

Exception (section 6): a server that has heard from a current leader within the minimum election
timeout, or is the leader, refuses RequestVote without updating its term, so a stray candidate
cannot depose a working leader.

## Time

Raft needs time for two timeouts: election (randomised) and heartbeat. Terms are not time.
`RaftNode` counts timer ticks instead of reading the clock, so a test controls time.
With a 10 ms tick: election timeout 15–30 ticks (150–300 ms, chosen at random), heartbeat every
5 ticks (50 ms). Many possible timeout values make split votes rare (section 5.2).

## Changes

| Part | Change |
|---|---|
| `TcpServer`, `TcpConnection`, `PeerClient` | none |
| Message classes and wire format | none |
| `RaftStorage`, `FileRaftStorage`, `InMemoryRaftStorage` | none; passed to `RaftNode` |
| `RaftClient`, `TestClient` | none |
| Handlers for peer messages and client writes | reduced to decode + enqueue |
| `GetServerLog`, `GetClusterInfo`, `RaftClientHello` handlers | read a status snapshot the driver publishes after each event |
| `Follower`, `Candidate`, `Leader` | rewritten: no threads, implement the `handle...` methods and `onTimerTick`; take over the logic in today's handlers |
| `PeerServer` | becomes the driver: queue, ticker, loop; implements `MessageSender` over the outbound connections |
| `RaftLog` | in-memory log with the Figure 2 checks; the roles save through `RaftStorage` |
| `PeerData`, ack-count map | replaced by `Progress` (nextIndex, matchIndex) |
| Term and election fields in `PeerServer` | replaced by `RaftState` (term, votedFor, commitIndex) |
| New: `RaftNode`, `MessageSender`, `Progress`, `RaftState` | the core |
| New: `StateMachine` (step 8) | applies committed entries |
| New: simulator (tests) | nodes + simulated network and ticks, invariant checks |
| Existing cluster tests | kept, must pass on the new path |

## Testing

The simulator (tests only, `com.mj.raft.core.sim`) runs 3 or 5 `RaftNode`s in one thread, each with
an `InMemoryRaftStorage` and a `MessageSender` that puts messages into a simulated network.
Messages are passed as objects; encoding is tested elsewhere.

Each tick: deliver the messages due (delay 0 to 3 ticks, in send order), then call `onTimerTick()`
on each running node, then run the checks.

A seed decides drops, delays, reordering, partitions and crashes. Crash = discard the node and its
queued messages; restart = a new node on the same storage. Crashing in the middle of a save is 7c.

Checks after every tick:
- at most one leader per term (section 5.2)
- a node's vote for a term never changes, and its term never goes back, across restarts
- from 7c: logs agree up to a common committed index; committed entries are never lost

After healing, a leader must appear within 1000 ticks, and every other node follows it.

Scenarios (6c), 100 seeds each, 3 and 5 nodes: no faults; leader cut off, then healed;
2000 ticks of random faults, then healed. A failure names its seed; `-Dsim.seed=N` reruns one.

## Delivery

Steps 6a to 7d in [PLAN.md](../PLAN.md). The core and the simulator are built beside the existing
server, which keeps working until 7d switches it to `RaftNode`; all cluster tests must then pass.

## Decisions

1. **Who sent a message** is worked out as today, with no wire change. Requests name their
   sender (`RequestVote`: candidate host and port; `AppendEntries`: `leaderId`). Responses arrive
   on the requester's outbound connection, whose `Member` is known. So `MessageSender` in
   `PeerServer` sends a request on the outbound connection to the member, and a response on the
   inbound connection that member's last request arrived on.
2. **Message classes:** `RaftNode` uses the existing message classes as plain data.
3. **Messages to a member that is not connected** (or whose connection has closed) are dropped.
   Raft tolerates this: heartbeats and elections retry.
