package com.mj.raft.core;

import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.ClusterConfig;
import com.mj.distributed.model.Member;
import com.mj.raft.storage.RaftStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * One server's Raft logic, following Figure 2 of the paper. It reaches disk and other servers
 * only through the RaftStorage and MessageSender it is given, and never reads the clock or starts
 * threads, so a test can drive it step by step.
 * <p>
 * Not thread-safe: one thread makes every call.
 */
public final class RaftNode {

    private static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);

    private final ClusterConfig config;
    private final MessageSender sender;
    private final RaftState state;
    private Role role = new Follower();

    /**
     * Loads the saved term, vote and log from storage.
     */
    public RaftNode(ClusterConfig config, RaftStorage storage, MessageSender sender) throws IOException {
        this.config = config;
        this.sender = sender;
        this.state = new RaftState(storage);
    }

    /**
     * RequestVote receiver (Figure 2, section 5.2). The same in every role: a candidate or leader
     * has voted for itself in its term, so it refuses others unless the term is higher, and a
     * higher term has already made it a follower.
     */
    public void handleRequestVote(Member from, RequestVoteMessage request) throws IOException {
        int term = request.getTerm();
        stepDownIfHigherTerm(term);

        boolean grant = term == state.currentTerm()
                && (state.votedFor() == null || state.votedFor().equals(from))
                && state.log.isAtMostAsUpToDateAs(request.getLastLogIndex(), request.getLastLogTerm());

        if (grant && !from.equals(state.votedFor())) {
            state.saveTermAndVote(term, from); // before the reply
        }
        LOG.info(config.self() + ": vote " + (grant ? "granted" : "refused") + " to " + from + " for term " + term);
        sender.send(from, new RequestVoteResponseMessage(state.currentTerm(),
                from.getHostString(), from.getPort(), grant));
    }

    public RaftStatus status() {
        return new RaftStatus(role.type(), state.currentTerm(), state.votedFor(), state.leader(),
                state.commitIndex(), state.log.lastIndex());
    }

    /**
     * Figure 2, rules for all servers: a message with a higher term makes this server
     * a follower in that term, with no vote cast yet.
     */
    private void stepDownIfHigherTerm(int term) throws IOException {
        if (term > state.currentTerm()) {
            state.saveTermAndVote(term, null);
            state.setLeader(null);
            role = new Follower();
        }
    }
}
