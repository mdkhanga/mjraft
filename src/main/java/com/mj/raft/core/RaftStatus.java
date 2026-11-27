package com.mj.raft.core;

import com.mj.distributed.model.Member;

/**
 * A snapshot of a node's state, for status queries and tests.
 *
 * @param votedFor     the candidate voted for in term, or null
 * @param leader       the leader of term, or null if not known
 * @param lastLogIndex -1 if the log is empty
 */
public record RaftStatus(RoleType role, int term, Member votedFor, Member leader, int commitIndex, int lastLogIndex) {
}
