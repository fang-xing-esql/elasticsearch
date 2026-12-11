/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Objects;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;

/**
 * Deletes a stored ES|QL stream: cancels its stream task if it still runs on this node, then removes what is stored. The counterpart
 * of {@code DeleteAsyncResultsService}, with the same order: cancel first, so the writer stops before its documents are removed.
 * <p>
 * The service does not check who the caller is, and must not be reachable from a REST or transport action until it does: see
 * {@link CancelStreamTaskService}, which has the same restriction.
 * <p>
 * These things differ from the async service:
 * <ul>
 *   <li>Everything that is not a stored stream is a {@link ResourceNotFoundException} with the id as its message.</li>
 *   <li>A failure of the storage or of the cancel is passed on (a {@code 500}), not turned into a not-found, which would tell the
 *   client the result is gone while it may still be stored.</li>
 *   <li>After a cancel, the delete waits until the stream has its final status, see {@link #waitForFinalStatus}.</li>
 * </ul>
 */
public class DeleteStreamResultsService {

    private static final Logger logger = LogManager.getLogger(DeleteStreamResultsService.class);

    /** How long a delete waits for the final status of a stream whose stream task it cancelled. */
    static final TimeValue FINAL_STATUS_TIMEOUT = TimeValue.timeValueSeconds(30);

    /** How long a delete waits between two reads of the status. */
    static final TimeValue FINAL_STATUS_POLL_INTERVAL = TimeValue.timeValueMillis(100);

    private final CancelStreamTaskService cancelService;
    private final Client client;
    private final ProjectResolver projectResolver;
    private final ThreadPool threadPool;
    private final TimeValue finalStatusTimeout;
    private final TimeValue finalStatusPollInterval;

    /**
     * @param client the client of the node. The stored stream is read and deleted with it, in the project of the request
     */
    public DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        Client client,
        ProjectResolver projectResolver,
        ThreadPool threadPool
    ) {
        this(cancelService, client, projectResolver, threadPool, FINAL_STATUS_TIMEOUT, FINAL_STATUS_POLL_INTERVAL);
    }

    DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        Client client,
        ProjectResolver projectResolver,
        ThreadPool threadPool,
        TimeValue finalStatusTimeout,
        TimeValue finalStatusPollInterval
    ) {
        this.cancelService = Objects.requireNonNull(cancelService);
        this.client = Objects.requireNonNull(client);
        this.projectResolver = Objects.requireNonNull(projectResolver);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.finalStatusTimeout = finalStatusTimeout;
        this.finalStatusPollInterval = finalStatusPollInterval;
    }

    /**
     * The listener gets {@link AcknowledgedResponse#TRUE}, a {@link ResourceNotFoundException} when no stream is stored under the id,
     * or the failure of the storage or of the cancel.
     *
     * @param forceRunning whether to delete a stream that has no stream task here and is still {@code RUNNING}. Without it that is a
     *                     {@code 409}: the stream task may have ended on its own while its writer still writes, and the writer's final
     *                     status would bring the metadata back. It is for a stream whose node has left the cluster, which nothing
     *                     writes any more
     */
    public void deleteStream(StreamId streamId, boolean forceRunning, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        final ActionListener<AcknowledgedResponse> answer = listener.delegateResponse((l, e) -> l.onFailure(asFailure(id, e)));
        cancelService.cancel(streamId, answer.delegateFailureAndWrap((l, cancelled) -> {
            if (cancelled) {
                waitForFinalStatus(id, false, threadPool.relativeTimeInMillis() + finalStatusTimeout.millis(), l);
            } else {
                deleteStored(id, forceRunning, l);
            }
        }));
    }

    /** No stream task was cancelled: delete what is stored. Nothing stored means there is no such stream. */
    private void deleteStored(String id, boolean forceRunning, ActionListener<AcknowledgedResponse> listener) {
        getMetadata(id, listener.delegateFailureAndWrap((l, metadata) -> {
            if (metadata == null) {
                l.onFailure(new ResourceNotFoundException(id));
            } else {
                deleteDocuments(metadata, forceRunning, false, l);
            }
        }));
    }

    /**
     * Deletes the stream once it has its final status, after its stream task was cancelled.
     * <p>
     * The cancel ends the task. The writer is not part of it: when it learns that the stream task was cancelled it indexes the final
     * status, and that write may still be on its way. It would bring the metadata of a deleted stream back. The final status is the
     * last thing the writer indexes, so once it is stored nothing more is coming.
     * <p>
     * The wait has an end, because a writer that failed never stores a final status: after the timeout the stream is deleted anyway.
     *
     * @param metadataSeen   whether this wait has read the metadata before. The index was not read before the cancel finished, so the
     *                       wait finds out whether anything is stored. If it has seen the metadata and it is gone now, another delete
     *                       removed the stream. If it has not, the writer may still store it, and the delete waits for that too
     * @param deadlineMillis when to stop waiting, in the relative time of the thread pool
     */
    private void waitForFinalStatus(String id, boolean metadataSeen, long deadlineMillis, ActionListener<AcknowledgedResponse> listener) {
        final boolean timedOut = threadPool.relativeTimeInMillis() >= deadlineMillis;
        getMetadata(id, ActionListener.wrap(metadata -> {
            if (metadata == null && (metadataSeen || timedOut)) {
                // Another delete removed the stream, or the writer stored nothing. The stream task was cancelled, as the caller asked.
                listener.onResponse(AcknowledgedResponse.TRUE);
            } else if (metadata == null) {
                waitForFinalStatusLater(id, false, deadlineMillis, listener);
            } else if (metadata.status() != StreamMetadata.Status.RUNNING) {
                deleteDocuments(metadata, false, true, listener);
            } else if (timedOut) {
                logger.warn(
                    "stream [{}] has no final status [{}] after its stream task was cancelled, deleting it anyway",
                    id,
                    finalStatusTimeout
                );
                deleteDocuments(metadata, true, true, listener);
            } else {
                waitForFinalStatusLater(id, true, deadlineMillis, listener);
            }
        }, e -> {
            if (metadataSeen == false && ExceptionsHelper.unwrapCause(e) instanceof NoShardAvailableActionException && timedOut == false) {
                // The first stream of a cluster creates the index, and the writer may be doing that right now. Until its shard has
                // started the index cannot be read, which is not a failure of the delete.
                waitForFinalStatusLater(id, false, deadlineMillis, listener);
            } else {
                listener.onFailure(e);
            }
        }));
    }

    private void waitForFinalStatusLater(
        String id,
        boolean metadataSeen,
        long deadlineMillis,
        ActionListener<AcknowledgedResponse> listener
    ) {
        threadPool.schedule(
            // Unlike the first call, which runs inside the callback of the cancel, this one has nothing that completes the listener if
            // it throws before the read is sent.
            ActionRunnable.wrap(listener, l -> waitForFinalStatus(id, metadataSeen, deadlineMillis, l)),
            finalStatusPollInterval,
            threadPool.generic()
        );
    }

    /**
     * @param cancelled whether this delete cancelled the stream task. Then a stream that is already gone is acknowledged: the caller's
     *                  stream task was stopped. Otherwise another delete was first, which is a not-found
     */
    private void deleteDocuments(
        StreamMetadata metadata,
        boolean forceRunning,
        boolean cancelled,
        ActionListener<AcknowledgedResponse> listener
    ) {
        new SystemIndexStreamDeleter(systemIndexClient()).delete(metadata, forceRunning, listener.delegateFailureAndWrap((l, deleted) -> {
            if (deleted || cancelled) {
                l.onResponse(AcknowledgedResponse.TRUE);
            } else {
                l.onFailure(new ResourceNotFoundException(metadata.streamId()));
            }
        }));
    }

    /**
     * Reads the metadata of a stream. The listener gets {@code null} when nothing is stored under the id: the reader answers a missing
     * document and a missing index with a {@link ResourceNotFoundException}, and a delete has to tell them from a failed read.
     */
    private void getMetadata(String id, ActionListener<StreamMetadata> listener) {
        new SystemIndexStreamReader(systemIndexClient()).getStreamMetadata(id, listener.delegateResponse((l, e) -> {
            if (e instanceof ResourceNotFoundException) {
                l.onResponse(null);
            } else {
                l.onFailure(e);
            }
        }));
    }

    private Client systemIndexClient() {
        return createSystemIndexClient(client, projectResolver.getProjectId());
    }

    /** A not-found becomes the same {@link ResourceNotFoundException} whatever its origin. Any other failure is logged and kept. */
    private static Exception asFailure(String id, Exception e) {
        if (ExceptionsHelper.status(ExceptionsHelper.unwrapCause(e)) == RestStatus.NOT_FOUND) {
            return new ResourceNotFoundException(id);
        }
        logger.warn(() -> Strings.format("failed to delete stream [%s]", id), e);
        return e;
    }
}
