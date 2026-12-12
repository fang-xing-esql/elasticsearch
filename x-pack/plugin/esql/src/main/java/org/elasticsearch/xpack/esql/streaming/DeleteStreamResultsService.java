/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;

import java.util.Objects;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;

/**
 * Deletes a stored ES|QL stream: cancels its stream task if it runs on this node, waits for the writer to finish, then removes what is
 * stored. The counterpart of {@code DeleteAsyncResultsService}.
 * <p>
 * It does not check who the caller is, so like {@link CancelStreamTaskService} it must not be reachable from an action yet.
 * <p>
 * Unlike the async service, a failure of the storage or of the cancel is passed on and not turned into a not-found, which would tell the
 * client that the result is gone while it may still be stored.
 */
public class DeleteStreamResultsService {

    private static final Logger logger = LogManager.getLogger(DeleteStreamResultsService.class);

    /** How long a delete waits for the writer of a stream whose stream task it cancelled, before it fails with a {@code 409}. */
    static final TimeValue FINAL_STATUS_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final CancelStreamTaskService cancelService;
    private final TaskManager taskManager;
    private final Client client;
    private final ProjectResolver projectResolver;
    private final ThreadPool threadPool;
    private final TimeValue finalStatusTimeout;

    /**
     * @param client the client of the node. The stored stream is read and deleted with it, in the project of the request
     */
    public DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        TaskManager taskManager,
        Client client,
        ProjectResolver projectResolver,
        ThreadPool threadPool
    ) {
        this(cancelService, taskManager, client, projectResolver, threadPool, FINAL_STATUS_TIMEOUT);
    }

    DeleteStreamResultsService(
        CancelStreamTaskService cancelService,
        TaskManager taskManager,
        Client client,
        ProjectResolver projectResolver,
        ThreadPool threadPool,
        TimeValue finalStatusTimeout
    ) {
        this.cancelService = Objects.requireNonNull(cancelService);
        this.taskManager = Objects.requireNonNull(taskManager);
        this.client = Objects.requireNonNull(client);
        this.projectResolver = Objects.requireNonNull(projectResolver);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.finalStatusTimeout = finalStatusTimeout;
    }

    /**
     * The listener gets {@link AcknowledgedResponse#TRUE}, a {@link ResourceNotFoundException} when no stream is stored under the id,
     * a {@code 409} when the stream may still be written, or the failure of the storage or of the cancel.
     *
     * @param forceRunning whether to delete a {@code RUNNING} stream that has no stream task here. Without it that is a {@code 409},
     *                     because its writer may still write and bring the metadata back. Set it for a stream whose node has left.
     */
    public void deleteStream(StreamId streamId, boolean forceRunning, ActionListener<AcknowledgedResponse> listener) {
        final String id = streamId.encoded();
        final ActionListener<AcknowledgedResponse> answer = listener.delegateResponse((l, e) -> l.onFailure(asFailure(id, e)));
        // Looked up before the cancel, because the task leaves the task manager when it ends.
        final EsqlStreamQueryRequestTask task = taskManager.getTask(streamId.taskId().getId()) instanceof EsqlStreamQueryRequestTask t
            && t.streamId().equals(streamId) ? t : null;
        if (task == null) {
            deleteStored(id, forceRunning, answer);
            return;
        }
        cancelService.cancel(streamId, answer.delegateFailureAndWrap((l, cancelled) -> {
            if (cancelled) {
                waitForFinalStatus(id, task, l);
            } else {
                // The stream has a final status already, or its stream task ended on its own.
                deleteStored(id, forceRunning, l);
            }
        }));
    }

    /** No stream task was cancelled, as in the async delete without a task: delete what is stored. */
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
     * The writer stores its final status a moment after the cancel, and that write would bring back a deleted stream. So this waits for
     * {@link EsqlStreamQueryRequestTask#storedFinalStatus()}. On a timeout the delete fails with a {@code 409} and deletes nothing.
     */
    private void waitForFinalStatus(String id, EsqlStreamQueryRequestTask task, ActionListener<AcknowledgedResponse> listener) {
        final SubscribableListener<Void> finished = new SubscribableListener<>();
        task.storedFinalStatus().addListener(finished);
        finished.addTimeout(finalStatusTimeout, threadPool, threadPool.generic());
        // The writer completes the hook on its own thread, in the context of the POST. The delete goes on in the context of its caller.
        finished.addListener(new ActionListener<>() {
            @Override
            public void onResponse(Void ignored) {
                ActionListener.run(listener, l -> deleteAfterFinished(id, l));
            }

            @Override
            public void onFailure(Exception e) {
                // Only the timeout fails it.
                listener.onFailure(
                    new ElasticsearchStatusException(
                        "stream [{}] is not finished [{}] after its stream task was cancelled, try again",
                        RestStatus.CONFLICT,
                        id,
                        finalStatusTimeout
                    )
                );
            }
        }, EsExecutors.DIRECT_EXECUTOR_SERVICE, threadPool.getThreadContext());
    }

    /** Nothing more is written, so the stored stream is read once and deleted. */
    private void deleteAfterFinished(String id, ActionListener<AcknowledgedResponse> listener) {
        getMetadata(id, listener.delegateFailureAndWrap((l, metadata) -> {
            if (metadata == null) {
                // Nothing was stored, or another delete was first. The cancel is what the caller asked for.
                l.onResponse(AcknowledgedResponse.TRUE);
                return;
            }
            final boolean running = metadata.status() == StreamMetadata.Status.RUNNING;
            if (running) {
                // The writer failed and dropped its final status.
                logger.warn("stream [{}] has no final status after its writer finished, deleting it anyway", id);
            }
            deleteDocuments(metadata, running, true, l);
        }));
    }

    /**
     * @param cancelled whether this delete cancelled the stream task. If so a stream that is already gone is acknowledged, otherwise
     *                  another delete was first and this one is a not-found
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

    /** The listener gets {@code null} when nothing is stored under the id, which the reader reports as a not-found. */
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

    /**
     * A not-found becomes the same {@link ResourceNotFoundException} whatever its origin. Any other failure is kept, and logged unless
     * it is one the client can act on, such as a conflict or a rejection.
     */
    private static Exception asFailure(String id, Exception e) {
        final RestStatus status = ExceptionsHelper.status(ExceptionsHelper.unwrapCause(e));
        if (status == RestStatus.NOT_FOUND) {
            return new ResourceNotFoundException(id);
        }
        if (status.getStatus() >= 500) {
            logger.warn(() -> Strings.format("failed to delete stream [%s]", id), e);
        }
        return e;
    }
}
