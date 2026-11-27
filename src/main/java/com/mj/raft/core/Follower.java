package com.mj.raft.core;

/**
 * Every server starts as a follower, and returns to it on seeing a higher term.
 * The election timeout and AppendEntries handling arrive in later steps.
 */
final class Follower implements Role {

    @Override
    public RoleType type() {
        return RoleType.FOLLOWER;
    }
}
