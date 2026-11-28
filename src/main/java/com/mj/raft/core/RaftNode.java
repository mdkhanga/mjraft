package com.mj.raft.core;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.AppendEntriesResponse;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.ClusterConfig;
import com.mj.distributed.model.Member;
import com.mj.raft.storage.RaftStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Random;

/**
 * One server's Raft logic, following Figure 2 of the paper. It reaches disk and other servers
 * only through the RaftStorage and MessageSender it is given, and never reads the clock or starts
 * threads, so a test can drive it step by step. Time arrives as {@link #onTimerTick()}.
 * <p>
 * Rules that are the same in every role are applied here; the rest is passed to the current role.
 * <p>
 * Not thread-safe: one thread makes every call.
 */
public final class RaftNode {

    private static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);

    /** The driver calls onTimerTick() every TICK_MILLIS. */
    public static final int TICK_MILLIS = 10;
    /** Election timeouts are chosen at random from this range (section 5.2): 150 to 300 ms. */
    static final int ELECTION_TIMEOUT_MIN_TICKS = 15;
    static final int ELECTION_TIMEOUT_MAX_TICKS = 30;
    static final int HEARTBEAT_INTERVAL_TICKS = 5;

    final ClusterConfig config;
    final MessageSender sender;
    final RaftState state;
    private final Random random;
    private Role role;

    /**
     * Loads the saved term, vote and log from storage, and starts as a follower.
     *
     * @param random chooses election timeouts; a fixed seed makes a test repeatable
     */
    public RaftNode(ClusterConfig config, RaftStorage storage, MessageSender sender, Random random) throws IOException {
        this.config = config;
        this.sender = sender;
        this.random = random;
        this.state = new RaftState(storage);
        this.role = new Follower(this);
    }

    /**
     * RequestVote receiver (Figure 2, section 5.2). Unlike the other RPCs, the role decides whether
     * to adopt a higher term: under section 6 a server with a current leader ignores the request
     * without updating its term.
     */
    public void handleRequestVote(Member from, RequestVoteMessage request) throws IOException {
        role.handleRequestVote(from, request);
    }

    public void handleRequestVoteResponse(Member from, RequestVoteResponseMessage response) throws IOException {
        stepDownIfHigherTerm(response.getTerm());
        role.handleRequestVoteResponse(from, response);
    }

    /**
     * AppendEntries receiver (Figure 2, sections 5.2 and 5.3).
     */
    public void handleAppendEntries(Member from, AppendEntriesMessage request) throws IOException {
        int term = request.getTerm();
        stepDownIfHigherTerm(term);
        if (term < state.currentTerm()) {
            // 1. Reply false if term < currentTerm; the reply tells a stale leader the current term
            sender.send(from, new AppendEntriesResponse(-1, state.currentTerm(), false));
            return;
        }
        if (role.type() == RoleType.CANDIDATE) {
            // section 5.2: another server won this term's election
            becomeFollower();
        }
        role.handleAppendEntries(from, request);
    }

    public void handleAppendEntriesResponse(Member from, AppendEntriesResponse response) throws IOException {
        stepDownIfHigherTerm(response.getTerm());
        role.handleAppendEntriesResponse(from, response);
    }

    /**
     * One timer interval, {@link #TICK_MILLIS}, has passed.
     */
    public void onTimerTick() throws IOException {
        role.onTimerTick();
    }

    public RaftStatus status() {
        return new RaftStatus(role.type(), state.currentTerm(), state.votedFor(), state.leader(),
                state.commitIndex(), state.log.lastIndex());
    }

    Role role() {
        return role;
    }

    void replyToVoteRequest(Member candidate, boolean granted) {
        LOG.info(config.self() + ": vote " + (granted ? "granted" : "refused") + " to " + candidate
                + " in term " + state.currentTerm());
        sender.send(candidate, new RequestVoteResponseMessage(state.currentTerm(),
                candidate.getHostString(), candidate.getPort(), granted));
    }

    void becomeFollower() {
        role = new Follower(this);
    }

    void becomeCandidate() throws IOException {
        Candidate candidate = new Candidate(this);
        role = candidate;
        LOG.info(config.self() + ": starting an election for term " + (state.currentTerm() + 1));
        candidate.startElection();
    }

    void becomeLeader() {
        Leader leader = new Leader(this);
        role = leader;
        leader.start();
    }

    int randomElectionTimeout() {
        return ELECTION_TIMEOUT_MIN_TICKS + random.nextInt(ELECTION_TIMEOUT_MAX_TICKS - ELECTION_TIMEOUT_MIN_TICKS + 1);
    }

    /**
     * Figure 2, rules for all servers: a message with a higher term makes this server
     * a follower in that term, with no vote cast yet.
     */
    void stepDownIfHigherTerm(int term) throws IOException {
        if (term > state.currentTerm()) {
            state.saveTermAndVote(term, null);
            state.setLeader(null);
            if (role.type() != RoleType.FOLLOWER) {
                becomeFollower();
            }
        }
    }
}
