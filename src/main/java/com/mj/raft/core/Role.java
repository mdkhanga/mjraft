package com.mj.raft.core;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.AppendEntriesResponse;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.Member;

import java.io.IOException;

/**
 * What differs between follower, candidate and leader. Rules that are the same in every role,
 * such as adopting a higher term, are applied by RaftNode first.
 * <p>
 * A role ignores a message that only matters to another role, such as a vote response
 * arriving after the election is over.
 */
interface Role {

    RoleType type();

    void onTimerTick() throws IOException;

    /**
     * Every role answers, so this has no default.
     */
    void handleRequestVote(Member from, RequestVoteMessage request) throws IOException;

    default void handleRequestVoteResponse(Member from, RequestVoteResponseMessage response) throws IOException {
    }

    /**
     * Called only with a request from the leader of the current term.
     */
    default void handleAppendEntries(Member from, AppendEntriesMessage request) throws IOException {
    }

    default void handleAppendEntriesResponse(Member from, AppendEntriesResponse response) throws IOException {
    }
}
