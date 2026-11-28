package com.mj.raft.core;

import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.Member;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/**
 * Figure 2, candidates: start an election, become leader with votes from a majority,
 * and start a new election if the election timeout passes first.
 */
final class Candidate implements Role {

    private final RaftNode node;
    private final int electionTimeout;
    private final Set<Member> votes = new HashSet<>();
    private int ticks;

    Candidate(RaftNode node) {
        this.node = node;
        this.electionTimeout = node.randomElectionTimeout();
    }

    @Override
    public RoleType type() {
        return RoleType.CANDIDATE;
    }

    /**
     * Increment currentTerm, vote for self, and send RequestVote to all other servers.
     */
    void startElection() throws IOException {
        Member self = node.config.self();
        int term = node.state.currentTerm() + 1;
        node.state.saveTermAndVote(term, self); // before asking anyone
        node.state.setLeader(null);
        votes.add(self);
        if (hasMajority()) {
            node.becomeLeader(); // a single-server cluster
            return;
        }
        RequestVoteMessage request = new RequestVoteMessage(term, self.getHostString(), self.getPort(),
                node.state.log.lastIndex(), node.state.log.lastTerm());
        for (Member m : node.config.others()) {
            node.sender.send(m, request);
        }
    }

    @Override
    public void onTimerTick() throws IOException {
        if (++ticks >= electionTimeout) {
            node.becomeCandidate(); // a split vote, or too few servers reachable: try a later term
        }
    }

    @Override
    public void handleRequestVote(Member from, RequestVoteMessage request) throws IOException {
        if (request.getTerm() > node.state.currentTerm()) {
            node.stepDownIfHigherTerm(request.getTerm()); // now a follower in that term, with no vote cast
            node.role().handleRequestVote(from, request);
            return;
        }
        node.replyToVoteRequest(from, false); // already voted for itself in this term
    }

    @Override
    public void handleRequestVoteResponse(Member from, RequestVoteResponseMessage response) throws IOException {
        if (response.getTerm() != node.state.currentTerm() || !response.getVote()
                || !node.config.members().contains(from)) {
            return;
        }
        votes.add(from); // a set, so a repeated reply counts once
        if (hasMajority()) {
            node.becomeLeader();
        }
    }

    private boolean hasMajority() {
        return votes.size() >= node.config.majority();
    }
}
