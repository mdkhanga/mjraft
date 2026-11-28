package com.mj.raft.core;

import com.mj.distributed.message.Message;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.ClusterConfig;
import com.mj.distributed.model.LogEntry;
import com.mj.distributed.model.Member;
import com.mj.raft.storage.InMemoryRaftStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The RequestVote receiver rules of Figure 2, on node A of a 3-server cluster.
 */
class RaftNodeVoteTest {

    private static final Member A = new Member("localhost", 5001);
    private static final Member B = new Member("localhost", 5002);
    private static final Member C = new Member("localhost", 5003);
    private static final ClusterConfig CONFIG = new ClusterConfig(A, List.of(A, B, C));

    private record Sent(Member to, Message message) {
    }

    private InMemoryRaftStorage storage;
    private final List<Sent> sent = new ArrayList<>();

    @BeforeEach
    void setUp() {
        storage = new InMemoryRaftStorage();
    }

    private RaftNode node() throws IOException {
        return new RaftNode(CONFIG, storage, (to, m) -> sent.add(new Sent(to, m)), new Random(1));
    }

    /**
     * @return the vote in the reply, after checking the reply went to the candidate
     */
    private boolean ask(RaftNode node, Member candidate, int term, int lastLogIndex, int lastLogTerm) throws IOException {
        sent.clear();
        node.handleRequestVote(candidate, new RequestVoteMessage(term, candidate.getHostString(), candidate.getPort(),
                lastLogIndex, lastLogTerm));
        assertEquals(1, sent.size(), "one reply");
        assertEquals(candidate, sent.get(0).to());
        return reply().getVote();
    }

    private RequestVoteResponseMessage reply() {
        return (RequestVoteResponseMessage) sent.get(0).message();
    }

    @Test
    void startsAsFollowerWithSavedTerm() throws IOException {
        storage.saveTermAndVote(4, B);

        RaftStatus s = node().status();

        assertEquals(RoleType.FOLLOWER, s.role());
        assertEquals(4, s.term());
        assertEquals(B, s.votedFor());
        assertNull(s.leader());
        assertEquals(-1, s.lastLogIndex());
    }

    @Test
    void grantsFirstCandidateInANewTerm() throws IOException {
        RaftNode node = node();

        assertTrue(ask(node, B, 1, -1, -1));

        assertEquals(1, reply().getTerm());
        assertEquals(1, storage.load().term());
        assertEquals(B, storage.load().votedFor());
    }

    @Test
    void refusesSecondCandidateInTheSameTerm() throws IOException {
        RaftNode node = node();
        ask(node, B, 1, -1, -1);

        assertFalse(ask(node, C, 1, -1, -1));

        assertEquals(B, node.status().votedFor());
    }

    @Test
    void grantsTheSameCandidateAgain() throws IOException {
        RaftNode node = node();
        ask(node, B, 1, -1, -1);

        // the first reply may have been lost, so the candidate asks again
        assertTrue(ask(node, B, 1, -1, -1));
    }

    @Test
    void refusesAnOlderTerm() throws IOException {
        storage.saveTermAndVote(5, null);
        RaftNode node = node();

        assertFalse(ask(node, B, 4, -1, -1));

        assertEquals(5, reply().getTerm(), "the reply tells the candidate the current term");
        assertNull(node.status().votedFor());
    }

    @Test
    void aHigherTermAllowsANewVote() throws IOException {
        RaftNode node = node();
        ask(node, B, 1, -1, -1);

        assertTrue(ask(node, C, 2, -1, -1));

        assertEquals(2, storage.load().term());
        assertEquals(C, storage.load().votedFor());
    }

    @Test
    void refusesACandidateWhoseLastTermIsOlder() throws IOException {
        storage.append(List.of(entry(1), entry(3)));
        RaftNode node = node();

        // a longer log does not help: the last term decides first
        assertFalse(ask(node, B, 4, 9, 2));

        assertEquals(4, node.status().term(), "the higher term is adopted even though the vote is refused");
        assertNull(storage.load().votedFor());
    }

    @Test
    void refusesACandidateWithAShorterLogInTheSameLastTerm() throws IOException {
        storage.append(List.of(entry(2), entry(2), entry(2)));
        RaftNode node = node();

        assertFalse(ask(node, B, 3, 1, 2));
    }

    @Test
    void grantsACandidateWithALaterLastTermAndAShorterLog() throws IOException {
        storage.append(List.of(entry(2), entry(2), entry(2)));
        RaftNode node = node();

        assertTrue(ask(node, B, 4, 0, 3));
    }

    @Test
    void grantsACandidateWithAnEqualLog() throws IOException {
        storage.append(List.of(entry(1), entry(2)));
        RaftNode node = node();

        assertTrue(ask(node, B, 3, 1, 2));
    }

    @Test
    void voteIsSavedBeforeTheReplyIsSent() throws IOException {
        List<Member> savedVoteWhenSending = new ArrayList<>();
        RaftNode node = new RaftNode(CONFIG, storage, (to, m) -> savedVoteWhenSending.add(storage.load().votedFor()),
                new Random(1));

        node.handleRequestVote(B, new RequestVoteMessage(1, B.getHostString(), B.getPort(), -1, -1));

        assertEquals(List.of(B), savedVoteWhenSending);
    }

    @Test
    void voteSurvivesARestart() throws IOException {
        ask(node(), B, 1, -1, -1);

        RaftNode restarted = node();

        assertFalse(ask(restarted, C, 1, -1, -1));
    }

    private static LogEntry entry(int term) {
        return new LogEntry(term, new byte[0]);
    }
}
