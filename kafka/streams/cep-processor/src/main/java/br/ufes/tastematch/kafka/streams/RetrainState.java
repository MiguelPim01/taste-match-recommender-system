package br.ufes.tastematch.kafka.streams;

public record RetrainState(
        long views,
        long comments,
        long reviews,
        int eventsInBatch,
        long completedBatches,
        boolean due
) {
    public static RetrainState empty() {
        return new RetrainState(0, 0, 0, 0, 0, false);
    }

    public RetrainState add(String interactionKind, int batchSize) {
        long nextViews = views + ("view".equals(interactionKind) ? 1 : 0);
        long nextComments = comments + ("comment".equals(interactionKind) ? 1 : 0);
        long nextReviews = reviews + ("review".equals(interactionKind) ? 1 : 0);
        int nextBatchCount = eventsInBatch + 1;
        boolean isDue = nextBatchCount >= batchSize;
        return new RetrainState(
                nextViews,
                nextComments,
                nextReviews,
                isDue ? 0 : nextBatchCount,
                completedBatches + (isDue ? 1 : 0),
                isDue
        );
    }
}
