package com.mj.raft.core.sim;

import com.mj.distributed.model.Member;
import com.mj.raft.core.RoleType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Elections on a simulated cluster, over many seeds. SimCluster checks election safety after
 * every step; these tests add faults and check that a leader is elected once they are healed.
 * <p>
 * To rerun one seed: ./gradlew test --tests '*ElectionSimulationTest' -Dsim.seed=37
 */
class ElectionSimulationTest {

    private static final int SEEDS = 100;
    private static final int LEADER_WITHIN_TICKS = 1000;

    static Stream<Arguments> runs() {
        String one = System.getProperty("sim.seed", "");
        IntStream seeds = one.isBlank() ? IntStream.range(0, SEEDS) : IntStream.of(Integer.parseInt(one));
        return seeds.boxed().flatMap(seed -> Stream.of(Arguments.of(3, seed), Arguments.of(5, seed)));
    }

    /**
     * With no faults, a leader is elected and heartbeats keep it leader: no further elections
     * in 2000 ticks (20 s).
     */
    @ParameterizedTest(name = "{0} servers, seed {1}")
    @MethodSource("runs")
    void noFaults(int size, int seed) throws IOException {
        SimCluster cluster = new SimCluster(size, seed);

        Member leader = cluster.awaitLeader(LEADER_WITHIN_TICKS);
        int term = cluster.status(leader).term();
        cluster.run(2000);

        assertEquals(RoleType.LEADER, cluster.status(leader).role());
        assertEquals(term, cluster.status(leader).term(), "no further elections");
    }

    /**
     * The leader is cut off from the rest, who elect a new leader in a later term. After healing,
     * the old leader sees the later term and becomes a follower of the new one.
     */
    @ParameterizedTest(name = "{0} servers, seed {1}")
    @MethodSource("runs")
    void leaderCutOff(int size, int seed) throws IOException {
        SimCluster cluster = new SimCluster(size, seed);
        Member old = cluster.awaitLeader(LEADER_WITHIN_TICKS);
        int oldTerm = cluster.status(old).term();
        List<Member> rest = cluster.members.stream().filter(m -> !m.equals(old)).toList();

        cluster.partition(List.of(old));
        Member next = cluster.awaitLeader(rest, LEADER_WITHIN_TICKS);
        assertTrue(cluster.status(next).term() > oldTerm);

        cluster.heal();
        assertEquals(next, cluster.awaitLeader(LEADER_WITHIN_TICKS));
        assertEquals(RoleType.FOLLOWER, cluster.status(old).role(), "the old leader stepped down");
    }

    /**
     * 2000 ticks of lost messages, partitions, crashes and restarts, with the safety checks
     * after every step. Once everything is healed, a leader must be elected.
     */
    @ParameterizedTest(name = "{0} servers, seed {1}")
    @MethodSource("runs")
    void randomFaults(int size, int seed) throws IOException {
        SimCluster cluster = new SimCluster(size, seed);
        cluster.setDropRate(0.05);

        for (int i = 0; i < 2000; i++) {
            injectFault(cluster);
            cluster.tick();
        }
        cluster.healAll();

        cluster.awaitLeader(LEADER_WITHIN_TICKS);
    }

    /**
     * About one fault every 100 ticks: a partition, a heal, a crash or a restart.
     */
    private static void injectFault(SimCluster cluster) throws IOException {
        Random random = cluster.random();
        if (random.nextInt(100) != 0) {
            return;
        }
        List<Member> members = new ArrayList<>(cluster.members);
        Collections.shuffle(members, random);
        Member m = members.get(0);
        switch (random.nextInt(4)) {
            case 0 -> cluster.partition(members.subList(0, 1 + random.nextInt(members.size() - 1)));
            case 1 -> cluster.heal();
            case 2 -> {
                if (cluster.isRunning(m)) {
                    cluster.crash(m);
                }
            }
            default -> {
                if (!cluster.isRunning(m)) {
                    cluster.restart(m);
                }
            }
        }
    }
}
