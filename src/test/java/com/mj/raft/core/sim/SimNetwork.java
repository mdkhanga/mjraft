package com.mj.raft.core.sim;

import com.mj.distributed.message.Message;
import com.mj.distributed.model.Member;
import com.mj.raft.core.MessageSender;

import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;

/**
 * A simulated network. Messages are delayed by 0 to MAX_DELAY_TICKS, may be dropped, and are lost
 * between the two sides of a partition. Every choice comes from the Random it is given.
 */
final class SimNetwork {

    static final int MAX_DELAY_TICKS = 3;

    record Envelope(long deliverAt, long seq, Member from, Member to, Message message) {
    }

    private final PriorityQueue<Envelope> inFlight = new PriorityQueue<>(
            Comparator.comparingLong(Envelope::deliverAt).thenComparingLong(Envelope::seq));
    private final Random random;
    // one side of the partition; empty when the network is whole
    private final Set<Member> sideA = new HashSet<>();
    private double dropRate;
    private long now;
    private long seq;

    SimNetwork(Random random) {
        this.random = random;
    }

    MessageSender senderFor(Member from) {
        return (to, message) -> send(from, to, message);
    }

    private void send(Member from, Member to, Message message) {
        if (random.nextDouble() < dropRate) {
            return;
        }
        inFlight.add(new Envelope(now + random.nextInt(MAX_DELAY_TICKS + 1), seq++, from, to, message));
    }

    void setTime(long tick) {
        now = tick;
    }

    /**
     * The next message due by now, or null. Messages across the partition are dropped here,
     * so a partition also catches messages already in flight.
     */
    Envelope nextDue() {
        while (!inFlight.isEmpty() && inFlight.peek().deliverAt() <= now) {
            Envelope e = inFlight.poll();
            if (sideA.contains(e.from()) == sideA.contains(e.to())) {
                return e;
            }
        }
        return null;
    }

    void setDropRate(double dropRate) {
        this.dropRate = dropRate;
    }

    void partition(Collection<Member> side) {
        sideA.clear();
        sideA.addAll(side);
    }

    void heal() {
        sideA.clear();
    }

    void dropMessagesTo(Member member) {
        inFlight.removeIf(e -> e.to().equals(member));
    }
}
