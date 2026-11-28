package com.mj.raft.core;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.model.Member;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Figure 2, leaders: send heartbeats so followers do not start elections.
 * Replicating entries and the commit rule come in step 7b.
 */
final class Leader implements Role {

    private static final Logger LOG = LoggerFactory.getLogger(Leader.class);

    private final RaftNode node;
    private int ticksSinceHeartbeat;

    Leader(RaftNode node) {
        this.node = node;
    }

    @Override
    public RoleType type() {
        return RoleType.LEADER;
    }

    /**
     * Upon election: send initial empty AppendEntries (heartbeat) to each server.
     */
    void start() {
        node.state.setLeader(node.config.self());
        LOG.info(node.config.self() + ": leader for term " + node.state.currentTerm());
        sendHeartbeats();
    }

    @Override
    public void onTimerTick() {
        if (++ticksSinceHeartbeat >= RaftNode.HEARTBEAT_INTERVAL_TICKS) {
            sendHeartbeats();
        }
    }

    /**
     * Section 6: a leader disregards RequestVote, keeping its term, so a stray candidate cannot depose it.
     */
    @Override
    public void handleRequestVote(Member from, RequestVoteMessage request) {
        node.replyToVoteRequest(from, false);
    }

    @Override
    public void handleAppendEntries(Member from, AppendEntriesMessage request) {
        // two leaders in one term: election safety is broken
        LOG.error(node.config.self() + ": leader for term " + request.getTerm() + " got AppendEntries from " + from);
    }

    private void sendHeartbeats() {
        ticksSinceHeartbeat = 0;
        Member self = node.config.self();
        AppendEntriesMessage heartbeat = new AppendEntriesMessage(node.state.currentTerm(),
                self.getHostString() + ":" + self.getPort(), 0,
                node.state.log.lastIndex(), node.state.log.lastTerm(), node.state.commitIndex());
        for (Member m : node.config.others()) {
            node.sender.send(m, heartbeat);
        }
    }
}
