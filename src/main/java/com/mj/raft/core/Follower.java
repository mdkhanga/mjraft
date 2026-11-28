package com.mj.raft.core;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.AppendEntriesResponse;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.model.Member;

import java.io.IOException;

/**
 * Figure 2, followers: respond to the leader, and become a candidate if the election timeout
 * passes without hearing from the current leader or granting a vote.
 */
final class Follower implements Role {

    private final RaftNode node;
    private final int electionTimeout;
    private int ticksSinceReset;
    // since the leader was last heard from; starts as "not recently"
    private int ticksSinceLeaderContact = RaftNode.ELECTION_TIMEOUT_MIN_TICKS;

    Follower(RaftNode node) {
        this.node = node;
        this.electionTimeout = node.randomElectionTimeout();
    }

    @Override
    public RoleType type() {
        return RoleType.FOLLOWER;
    }

    @Override
    public void onTimerTick() throws IOException {
        if (ticksSinceLeaderContact < Integer.MAX_VALUE) {
            ticksSinceLeaderContact++;
        }
        if (++ticksSinceReset >= electionTimeout) {
            node.becomeCandidate();
        }
    }

    void resetElectionTimer() {
        ticksSinceReset = 0;
    }

    /**
     * Figure 2, RequestVote receiver: grant if votedFor is null or the candidate, and the
     * candidate's log is at least as up to date as ours (section 5.4.1).
     */
    @Override
    public void handleRequestVote(Member from, RequestVoteMessage request) throws IOException {
        if (ticksSinceLeaderContact < RaftNode.ELECTION_TIMEOUT_MIN_TICKS) {
            // section 6: heard from a current leader within the minimum election timeout,
            // so neither update the term nor grant the vote; a stray candidate cannot depose it
            node.replyToVoteRequest(from, false);
            return;
        }
        int term = request.getTerm();
        node.stepDownIfHigherTerm(term);
        RaftState state = node.state;

        // after the step-down, a term below currentTerm is the only kind left to refuse
        boolean grant = term == state.currentTerm()
                && (state.votedFor() == null || state.votedFor().equals(from))
                && state.log.isAtMostAsUpToDateAs(request.getLastLogIndex(), request.getLastLogTerm());

        if (grant && !from.equals(state.votedFor())) {
            state.saveTermAndVote(term, from); // before the reply
        }
        if (grant) {
            resetElectionTimer();
        }
        node.replyToVoteRequest(from, grant);
    }

    /**
     * A heartbeat for now. Appending entries and advancing commitIndex come in step 7a.
     */
    @Override
    public void handleAppendEntries(Member from, AppendEntriesMessage request) throws IOException {
        node.state.setLeader(from);
        ticksSinceLeaderContact = 0;
        resetElectionTimer();
        // 2. Reply false if the log does not contain an entry at prevLogIndex whose term matches prevLogTerm
        boolean success = node.state.log.matches(request.getPrevIndex(), request.getPrevTerm());
        int matchIndex = success ? request.getPrevIndex() : -1;
        node.sender.send(from, new AppendEntriesResponse(matchIndex, node.state.currentTerm(), success));
    }
}
