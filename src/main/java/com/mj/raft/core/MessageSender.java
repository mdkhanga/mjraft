package com.mj.raft.core;

import com.mj.distributed.message.Message;
import com.mj.distributed.model.Member;

/**
 * How RaftNode reaches other members. Sockets in the server, a simulated network in tests.
 */
public interface MessageSender {

    /**
     * Queues the message for the member and returns at once. Dropped if the member is not connected.
     */
    void send(Member to, Message message);
}
