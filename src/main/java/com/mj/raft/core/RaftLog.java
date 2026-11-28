package com.mj.raft.core;

import com.mj.distributed.model.LogEntry;

import java.util.ArrayList;
import java.util.List;

/**
 * The log held in memory. Indexes start at 0; an empty log has last index and last term -1.
 * Saving is done by the caller through RaftStorage, before changing this.
 */
final class RaftLog {

    private final List<LogEntry> entries;

    RaftLog(List<LogEntry> saved) {
        entries = new ArrayList<>(saved);
    }

    int lastIndex() {
        return entries.size() - 1;
    }

    int lastTerm() {
        return entries.isEmpty() ? -1 : entries.get(entries.size() - 1).getTerm();
    }

    /**
     * @return true if the log has an entry at index with this term; index -1 (before the first entry) always matches
     */
    boolean matches(int index, int term) {
        if (index == -1) {
            return true;
        }
        return index >= 0 && index <= lastIndex() && entries.get(index).getTerm() == term;
    }

    /**
     * Section 5.4.1: the log whose last entry has the later term is more up to date;
     * with equal last terms, the longer log is.
     */
    boolean isAtMostAsUpToDateAs(int otherLastIndex, int otherLastTerm) {
        if (otherLastTerm != lastTerm()) {
            return otherLastTerm > lastTerm();
        }
        return otherLastIndex >= lastIndex();
    }
}
