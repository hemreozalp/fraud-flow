package dev.fraudflow.transaction.config;

import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

final class SequenceBackOff implements BackOff {

    private final long[] intervals;

    SequenceBackOff(long... intervals) {
        this.intervals = intervals.clone();
    }

    @Override
    public BackOffExecution start() {
        return new BackOffExecution() {
            private int index;

            @Override
            public long nextBackOff() {
                return index < intervals.length ? intervals[index++] : STOP;
            }
        };
    }
}
