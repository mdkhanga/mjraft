package com.mj.raft.core;

import com.mj.distributed.model.Member;
import com.mj.raft.storage.PersistentState;
import com.mj.raft.storage.RaftStorage;

import java.io.IOException;

/**
 * The state Figure 2 lists for all servers. currentTerm and votedFor change only through
 * {@link #saveTermAndVote}, which writes them to storage first.
 */
final class RaftState {

    private final RaftStorage storage;

    private int currentTerm;
    private Member votedFor;
    private Member leader;
    private int commitIndex = -1;
    final RaftLog log;

    RaftState(RaftStorage storage) throws IOException {
        this.storage = storage;
        PersistentState saved = storage.load();
        currentTerm = saved.term();
        votedFor = saved.votedFor();
        log = new RaftLog(saved.log());
    }

    void saveTermAndVote(int term, Member votedFor) throws IOException {
        storage.saveTermAndVote(term, votedFor);
        this.currentTerm = term;
        this.votedFor = votedFor;
    }

    int currentTerm() {
        return currentTerm;
    }

    Member votedFor() {
        return votedFor;
    }

    Member leader() {
        return leader;
    }

    void setLeader(Member leader) {
        this.leader = leader;
    }

    int commitIndex() {
        return commitIndex;
    }
}
