package com.mj.raft.core;

/**
 * What differs between follower, candidate and leader. Rules that are the same in every role,
 * such as answering RequestVote, are in RaftNode.
 */
interface Role {

    RoleType type();
}
