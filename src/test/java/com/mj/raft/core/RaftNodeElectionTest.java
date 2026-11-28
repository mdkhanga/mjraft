package com.mj.raft.core;

import com.mj.distributed.message.AppendEntriesMessage;
import com.mj.distributed.message.AppendEntriesResponse;
import com.mj.distributed.message.Message;
import com.mj.distributed.message.RequestVoteMessage;
import com.mj.distributed.message.RequestVoteResponseMessage;
import com.mj.distributed.model.ClusterConfig;
import com.mj.distributed.model.Member;
import com.mj.raft.storage.InMemoryRaftStorage;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.mj.raft.core.RaftNode.ELECTION_TIMEOUT_MAX_TICKS;
import static com.mj.raft.core.RaftNode.ELECTION_TIMEOUT_MIN_TICKS;
import static com.mj.raft.core.RaftNode.HEARTBEAT_INTERVAL_TICKS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Elections on node A, driven by hand: timer ticks and messages from B, C, D and E.
 * Election timeouts are always the longest, so tests know exactly when they fire.
 */
class RaftNodeElectionTest {

    private static final Member A = new Member("localhost", 5001);
    private static final Member B = new Member("localhost", 5002);
    private static final Member C = new Member("localhost", 5003);
    private static final Member D = new Member("localhost", 5004);
    private static final Member E = new Member("localhost", 5005);
    private static final ClusterConfig THREE = new ClusterConfig(A, List.of(A, B, C));
    private static final ClusterConfig FIVE = new ClusterConfig(A, List.of(A, B, C, D, E));

    private record Sent(Member to, Message message) {
    }

    private final InMemoryRaftStorage storage = new InMemoryRaftStorage();
    private final List<Sent> sent = new ArrayList<>();

    // always picks the longest election timeout
    private static final class LongestTimeout extends Random {
        @Override
        public int nextInt(int bound) {
            return bound - 1;
        }
    }

    private RaftNode node(ClusterConfig config) throws IOException {
        return new RaftNode(config, storage, (to, m) -> sent.add(new Sent(to, m)), new LongestTimeout());
    }

    private static void tick(RaftNode node, int ticks) throws IOException {
        for (int i = 0; i < ticks; i++) {
            node.onTimerTick();
        }
    }

    private <T extends Message> List<Member> sentTo(Class<T> type) {
        return sent.stream().filter(s -> type.isInstance(s.message())).map(Sent::to).toList();
    }

    private RaftNode candidate(ClusterConfig config) throws IOException {
        RaftNode node = node(config);
        tick(node, ELECTION_TIMEOUT_MAX_TICKS);
        assertEquals(RoleType.CANDIDATE, node.status().role());
        return node;
    }

    private RaftNode leader() throws IOException {
        RaftNode node = candidate(THREE);
        node.handleRequestVoteResponse(B, granted(1));
        assertEquals(RoleType.LEADER, node.status().role());
        return node;
    }

    private static RequestVoteResponseMessage granted(int term) {
        return new RequestVoteResponseMessage(term, A.getHostString(), A.getPort(), true);
    }

    private static AppendEntriesMessage heartbeat(Member leader, int term) {
        return new AppendEntriesMessage(term, leader.getHostString() + ":" + leader.getPort(), 0, -1, -1, -1);
    }

    private static RequestVoteMessage voteRequest(Member candidate, int term) {
        return new RequestVoteMessage(term, candidate.getHostString(), candidate.getPort(), -1, -1);
    }

    @Test
    void followerStandsForElectionWhenTheTimeoutPasses() throws IOException {
        RaftNode node = node(THREE);

        tick(node, ELECTION_TIMEOUT_MAX_TICKS - 1);
        assertEquals(RoleType.FOLLOWER, node.status().role());

        tick(node, 1);
        assertEquals(RoleType.CANDIDATE, node.status().role());
        assertEquals(1, node.status().term());
        assertEquals(A, storage.load().votedFor(), "votes for itself, saved");
        assertEquals(List.of(B, C), sentTo(RequestVoteMessage.class));
    }

    @Test
    void candidateWithAMajorityBecomesLeaderAndSendsHeartbeats() throws IOException {
        RaftNode node = candidate(THREE);
        sent.clear();

        node.handleRequestVoteResponse(B, granted(1));

        assertEquals(RoleType.LEADER, node.status().role());
        assertEquals(A, node.status().leader());
        assertEquals(List.of(B, C), sentTo(AppendEntriesMessage.class));
    }

    @Test
    void aVoteFromTheSameServerCountsOnce() throws IOException {
        RaftNode node = candidate(FIVE); // needs 3 votes

        node.handleRequestVoteResponse(B, granted(1));
        node.handleRequestVoteResponse(B, granted(1));

        assertEquals(RoleType.CANDIDATE, node.status().role());
        node.handleRequestVoteResponse(C, granted(1));
        assertEquals(RoleType.LEADER, node.status().role());
    }

    @Test
    void refusedAndOutOfDateVotesDoNotCount() throws IOException {
        RaftNode node = candidate(THREE);

        node.handleRequestVoteResponse(B, new RequestVoteResponseMessage(1, A.getHostString(), A.getPort(), false));
        node.handleRequestVoteResponse(C, granted(0)); // a reply from an earlier election

        assertEquals(RoleType.CANDIDATE, node.status().role());
    }

    @Test
    void candidateStartsANewElectionWhenTheTimeoutPasses() throws IOException {
        RaftNode node = candidate(THREE);
        sent.clear();

        tick(node, ELECTION_TIMEOUT_MAX_TICKS);

        assertEquals(RoleType.CANDIDATE, node.status().role());
        assertEquals(2, node.status().term());
        assertEquals(List.of(B, C), sentTo(RequestVoteMessage.class));
    }

    @Test
    void singleServerElectsItself() throws IOException {
        RaftNode node = node(ClusterConfig.single(A));

        tick(node, ELECTION_TIMEOUT_MAX_TICKS);

        assertEquals(RoleType.LEADER, node.status().role());
        assertEquals(1, node.status().term());
    }

    @Test
    void leaderSendsHeartbeatsEveryInterval() throws IOException {
        RaftNode node = leader();
        sent.clear();

        tick(node, HEARTBEAT_INTERVAL_TICKS - 1);
        assertTrue(sent.isEmpty());

        tick(node, 1);
        assertEquals(List.of(B, C), sentTo(AppendEntriesMessage.class));
    }

    @Test
    void leaderStaysLeaderWithoutTimingOut() throws IOException {
        RaftNode node = leader();

        tick(node, 10 * ELECTION_TIMEOUT_MAX_TICKS);

        assertEquals(RoleType.LEADER, node.status().role());
        assertEquals(1, node.status().term());
    }

    @Test
    void heartbeatsKeepAFollowerFromStandingForElection() throws IOException {
        RaftNode node = node(THREE);

        for (int i = 0; i < 10; i++) {
            tick(node, ELECTION_TIMEOUT_MAX_TICKS - 1);
            node.handleAppendEntries(B, heartbeat(B, 1));
        }

        assertEquals(RoleType.FOLLOWER, node.status().role());
        assertEquals(B, node.status().leader());
        assertEquals(1, node.status().term());
    }

    @Test
    void grantingAVoteResetsTheElectionTimer() throws IOException {
        RaftNode node = node(THREE);
        tick(node, ELECTION_TIMEOUT_MAX_TICKS - 1);

        node.handleRequestVote(B, voteRequest(B, 1));
        tick(node, ELECTION_TIMEOUT_MAX_TICKS - 1);

        assertEquals(RoleType.FOLLOWER, node.status().role());
    }

    @Test
    void candidateBecomesFollowerOnHearingFromTheLeaderOfItsTerm() throws IOException {
        RaftNode node = candidate(THREE);

        node.handleAppendEntries(B, heartbeat(B, 1));

        assertEquals(RoleType.FOLLOWER, node.status().role());
        assertEquals(B, node.status().leader());
        assertEquals(1, node.status().term());
    }

    @Test
    void leaderStepsDownOnSeeingAHigherTerm() throws IOException {
        RaftNode node = leader();

        node.handleAppendEntriesResponse(B, new AppendEntriesResponse(-1, 2, false));

        assertEquals(RoleType.FOLLOWER, node.status().role());
        assertEquals(2, node.status().term());
        assertNull(node.status().leader());
    }

    @Test
    void appendEntriesFromAnOldTermIsRefused() throws IOException {
        storage.saveTermAndVote(3, null);
        RaftNode node = node(THREE);

        node.handleAppendEntries(B, heartbeat(B, 2));

        AppendEntriesResponse reply = (AppendEntriesResponse) sent.get(0).message();
        assertFalse(reply.isSuccess());
        assertEquals(3, reply.getTerm(), "tells the old leader the current term");
        assertNull(node.status().leader());
    }

    @Test
    void heartbeatIsRefusedIfTheLogDoesNotMatch() throws IOException {
        RaftNode node = node(THREE);

        node.handleAppendEntries(B, new AppendEntriesMessage(1, "localhost:5002", 0, 4, 1, -1));

        assertFalse(((AppendEntriesResponse) sent.get(0).message()).isSuccess());
        assertEquals(B, node.status().leader(), "still the leader, its log just needs repair (step 7)");
    }

    @Test
    void followerThatHeardFromTheLeaderIgnoresVoteRequests() throws IOException {
        RaftNode node = node(THREE);
        node.handleAppendEntries(B, heartbeat(B, 1));
        sent.clear();

        node.handleRequestVote(C, voteRequest(C, 2));

        assertFalse(((RequestVoteResponseMessage) sent.get(0).message()).getVote());
        assertEquals(1, node.status().term(), "section 6: the term is not updated either");
    }

    @Test
    void followerVotesOnceTheLeaderHasBeenQuietForTheMinimumTimeout() throws IOException {
        RaftNode node = node(THREE);
        node.handleAppendEntries(B, heartbeat(B, 1));
        tick(node, ELECTION_TIMEOUT_MIN_TICKS);
        sent.clear();

        node.handleRequestVote(C, voteRequest(C, 2));

        assertTrue(((RequestVoteResponseMessage) sent.get(0).message()).getVote());
        assertEquals(2, node.status().term());
    }

    @Test
    void candidateRefusesAnotherCandidateInItsTerm() throws IOException {
        RaftNode node = candidate(THREE);
        sent.clear();

        node.handleRequestVote(C, voteRequest(C, 1));

        assertFalse(((RequestVoteResponseMessage) sent.get(0).message()).getVote());
        assertEquals(RoleType.CANDIDATE, node.status().role());
    }

    @Test
    void candidateVotesForAHigherTermAndBecomesFollower() throws IOException {
        RaftNode node = candidate(THREE);
        sent.clear();

        node.handleRequestVote(C, voteRequest(C, 2));

        assertTrue(((RequestVoteResponseMessage) sent.get(0).message()).getVote());
        assertEquals(RoleType.FOLLOWER, node.status().role());
        assertEquals(C, storage.load().votedFor());
    }

    @Test
    void leaderIgnoresVoteRequests() throws IOException {
        RaftNode node = leader();
        sent.clear();

        node.handleRequestVote(C, voteRequest(C, 5));

        assertFalse(((RequestVoteResponseMessage) sent.get(0).message()).getVote());
        assertEquals(RoleType.LEADER, node.status().role());
        assertEquals(1, node.status().term());
    }
}
