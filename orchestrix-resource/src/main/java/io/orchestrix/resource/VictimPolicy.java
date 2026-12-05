package io.orchestrix.resource;

import java.util.*;
import static io.orchestrix.common.Models.*;

public final class VictimPolicy {
    public record Candidate(AttemptKey key, int priority, int locks, long runtimeMillis, long retryCost) {}

    /** Prefers lower priority and less work to unwind. @param candidates live cycle participants @return selected attempt */
    public AttemptKey choose(List<Candidate> candidates) {
        return candidates.stream().min(Comparator.comparingInt(Candidate::priority).thenComparingInt(Candidate::locks)
                .thenComparingLong(Candidate::runtimeMillis).thenComparingLong(Candidate::retryCost)
                .thenComparing(candidate -> candidate.key().executionId())).orElseThrow().key();
    }
}
