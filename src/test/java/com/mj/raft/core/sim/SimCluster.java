package com.mj.raft.core.sim;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.AppendEntriesResponse;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.ClusterConfig;
import com.mj.distributed.model.Member;
import com.mj.raft.core.RaftNode;
import com.mj.raft.core.RaftStatus;
import com.mj.raft.core.RoleType;
import com.mj.raft.storage.InMemoryRaftStorage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * A cluster of RaftNodes on a SimNetwork, run one tick at a time in the test's thread.
 * After every message and every timer tick it checks that:
 * <ul>
 *   <li>there is at most one leader per term (section 5.2)</li>
 *   <li>a node's vote for a term never changes, across restarts</li>
 *   <li>a node's term never goes back, across restarts</li>
 * </ul>
 * A broken check throws AssertionError.
 */
final class SimCluster {

    final List<Member> members = new ArrayList<>();
    private final Random random;
    private final SimNetwork network;
    private final Map<Member, InMemoryRaftStorage> storage = new HashMap<>();
    private final Map<Member, Random> timeouts = new HashMap<>();
    private final Map<Member, RaftNode> running = new HashMap<>();
    private long tick;

    private final Map<Integer, Member> leaderOfTerm = new HashMap<>();
    private final Map<Member, Map<Integer, Member>> voteInTerm = new HashMap<>();
    private final Map<Member, Integer> highestTerm = new HashMap<>();

    SimCluster(int size, long seed) throws IOException {
        random = new Random(seed);
        network = new SimNetwork(random);
        for (int i = 0; i < size; i++) {
            members.add(new Member("localhost", 5001 + i));
        }
        for (Member m : members) {
            storage.put(m, new InMemoryRaftStorage());
            // its own Random, so restarting one node does not change the others' timeouts
            timeouts.put(m, new Random(random.nextLong()));
            restart(m);
        }
    }

    Random random() {
        return random;
    }

    RaftStatus status(Member m) {
        return running.get(m).status();
    }

    boolean isRunning(Member m) {
        return running.containsKey(m);
    }

    void tick() throws IOException {
        network.setTime(++tick);
        for (SimNetwork.Envelope e; (e = network.nextDue()) != null; ) {
            deliver(e);
        }
        for (Member m : members) {
            RaftNode node = running.get(m);
            if (node != null) {
                node.onTimerTick();
                check();
            }
        }
    }

    void run(int ticks) throws IOException {
        for (int i = 0; i < ticks; i++) {
            tick();
        }
    }

    private void deliver(SimNetwork.Envelope e) throws IOException {
        RaftNode node = running.get(e.to());
        if (node == null) {
            return;
        }
        switch (e.message()) {
            case RequestVoteMessage m -> node.handleRequestVote(e.from(), m);
            case RequestVoteResponseMessage m -> node.handleRequestVoteResponse(e.from(), m);
            case AppendEntriesMessage m -> node.handleAppendEntries(e.from(), m);
            case AppendEntriesResponse m -> node.handleAppendEntriesResponse(e.from(), m);
            default -> throw new IllegalStateException("Unexpected message " + e.message());
        }
        check();
    }

    // ---- faults

    void crash(Member m) {
        running.remove(m);
        network.dropMessagesTo(m);
    }

    /**
     * A new node on the same storage, so it loads the saved term and vote.
     */
    void restart(Member m) throws IOException {
        ClusterConfig config = new ClusterConfig(m, members);
        running.put(m, new RaftNode(config, storage.get(m), network.senderFor(m), timeouts.get(m)));
        check();
    }

    void partition(Collection<Member> side) {
        network.partition(side);
    }

    void heal() {
        network.heal();
    }

    void setDropRate(double dropRate) {
        network.setDropRate(dropRate);
    }

    /**
     * Restarts crashed nodes, heals the partition and stops dropping messages.
     */
    void healAll() throws IOException {
        for (Member m : members) {
            if (!isRunning(m)) {
                restart(m);
            }
        }
        heal();
        setDropRate(0);
    }

    // ---- liveness

    Member awaitLeader(int maxTicks) throws IOException {
        return awaitLeader(members, maxTicks);
    }

    /**
     * Runs until one of the nodes is leader in the highest term among them and the others follow it.
     */
    Member awaitLeader(Collection<Member> nodes, int maxTicks) throws IOException {
        for (int i = 0; i <= maxTicks; i++) {
            Member leader = agreedLeader(nodes);
            if (leader != null) {
                return leader;
            }
            tick();
        }
        throw failure("no leader among " + nodes + " within " + maxTicks + " ticks: " + statuses());
    }

    private Member agreedLeader(Collection<Member> nodes) {
        int term = nodes.stream().mapToInt(m -> status(m).term()).max().orElseThrow();
        Member leader = nodes.stream()
                .filter(m -> status(m).role() == RoleType.LEADER && status(m).term() == term)
                .findFirst().orElse(null);
        if (leader == null) {
            return null;
        }
        for (Member m : nodes) {
            RaftStatus s = status(m);
            if (!m.equals(leader) && (s.role() != RoleType.FOLLOWER || !leader.equals(s.leader()))) {
                return null;
            }
        }
        return leader;
    }

    // ---- safety checks

    private void check() {
        for (Member m : members) {
            RaftNode node = running.get(m);
            if (node == null) {
                continue;
            }
            RaftStatus s = node.status();

            int highest = highestTerm.getOrDefault(m, 0);
            if (s.term() < highest) {
                throw failure(m + " went back from term " + highest + " to " + s.term());
            }
            highestTerm.put(m, s.term());

            if (s.votedFor() != null) {
                Member earlier = voteInTerm.computeIfAbsent(m, k -> new HashMap<>()).putIfAbsent(s.term(), s.votedFor());
                if (earlier != null && !earlier.equals(s.votedFor())) {
                    throw failure(m + " voted for " + earlier + " and " + s.votedFor() + " in term " + s.term());
                }
            }

            if (s.role() == RoleType.LEADER) {
                Member earlier = leaderOfTerm.putIfAbsent(s.term(), m);
                if (earlier != null && !earlier.equals(m)) {
                    throw failure("two leaders in term " + s.term() + ": " + earlier + " and " + m);
                }
            }
        }
    }

    private AssertionError failure(String message) {
        return new AssertionError("tick " + tick + ": " + message);
    }

    private String statuses() {
        StringBuilder sb = new StringBuilder();
        for (Member m : members) {
            sb.append("\n  ").append(m).append(' ').append(isRunning(m) ? status(m) : "crashed");
        }
        return sb.toString();
    }
}
