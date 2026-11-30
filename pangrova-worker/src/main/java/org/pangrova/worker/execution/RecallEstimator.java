/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.worker.execution;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Computes retrieval quality metrics by comparing ANN results against
 * a brute-force ground truth baseline.
 *
 * <p>Stateless utility — all methods are static and thread-safe.</p>
 */
public final class RecallEstimator {

    private RecallEstimator() {}

    /**
     * Computes Recall@K: the fraction of ground-truth top-K results
     * that appear among the first K returned positions. Duplicate results consume a position
     * but never earn extra credit.
     *
     * @param annRowIds    row IDs returned by the ANN search
     * @param groundTruth  row IDs returned by brute-force search (the baseline)
     * @param k            the K value for Recall@K
     * @return recall in [0.0, 1.0]
     */
    public static double recallAtK(List<Long> annRowIds, List<Long> groundTruth, int k) {
        return measure(annRowIds, groundTruth, k, k);
    }

    /** Recall of the entire candidate pool before final ranking, not final-result Recall@K. */
    public static double candidateRecall(List<Long> candidates, List<Long> groundTruth, int k) {
        return measure(candidates, groundTruth, k, Integer.MAX_VALUE);
    }

    private static double measure(List<Long> results, List<Long> truth, int k, int limit) {
        if (k <= 0 || truth == null || results == null) {
            throw new IllegalArgumentException("positive k, ground truth and results are required");
        }
        int size = Math.min(k, truth.size());
        if (size == 0) return 1.0;
        Set<Long> unmatched = new HashSet<>(truth.subList(0, size));
        if (unmatched.size() != size || unmatched.contains(null)) {
            throw new IllegalArgumentException("ground-truth top K requires unique non-null row IDs");
        }
        int end = Math.min(limit, results.size());
        for (int i = 0; i < end; i++) unmatched.remove(results.get(i));
        return (double) (size - unmatched.size()) / size;
    }

    /**
     * Computes the standard deviation of distance scores, indicating
     * how spread out the result distances are.
     *
     * @param distances the distance scores from search results
     * @return standard deviation, or 0.0 if fewer than 2 values
     */
    public static double scoreSpread(List<Double> distances) {
        if (distances.size() < 2) {
            return 0.0;
        }
        double mean = distances.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        double variance = distances.stream()
                .mapToDouble(d -> (d - mean) * (d - mean))
                .average().orElse(0.0);
        return Math.sqrt(variance);
    }
}
