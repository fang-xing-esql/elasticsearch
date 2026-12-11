/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * {@link DeleteStreamResultsService} against the real stream index and the real {@link TaskManager} of one node. The documents of a
 * stream are stored directly, as the writer of the stream POST does, and the stream tasks are registered tasks that end when they are
 * cancelled. Cancelling a stream task and reading its status is tested in {@code CancelStreamTaskServiceIT}, and deleting the documents
 * in {@code SystemIndexStreamDeleterIT}: this tests how the service puts them together.
 */
public class DeleteStreamResultsServiceIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue SHORT_WAIT = TimeValue.timeValueMillis(300);

    private String nodeName;
    private String nodeId;
    private ThreadPool threadPool;
    private TaskManager taskManager;
    private final List<Runnable> cleanups = new ArrayList<>();

    @Before
    public void chooseNode() {
        nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
        threadPool = internalCluster().getInstance(ThreadPool.class, nodeName);
        taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
    }

    @After
    public void unregisterTasks() {
        cleanups.forEach(Runnable::run);
    }

    // ---- which stream ----

    public void testUnknownIdIsNotFound() {
        StreamId id = streamId();
        assertNotFound(id, deleteFailure(service(client(nodeName)), id, false));
    }

    public void testSecondDeleteIsNotFound() {
        String id = storeStream(2, Final.COMPLETE);
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNotFound(StreamId.decode(id), deleteFailure(service(client(nodeName)), StreamId.decode(id), false));
    }

    // ---- a stream without a stream task ----

    public void testStoredStreamIsDeletedWithItsPages() {
        Final status = randomFrom(Final.values());
        String id = storeStream(randomIntBetween(0, 5), status);
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, randomIntBetween(0, 5));
    }

    public void testExpiredStreamIsDeleted() {
        String id = storeStream(1, Final.COMPLETE, Instant.now().minusSeconds(3600));
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    public void testRunningStreamWithoutStreamTaskIsAConflictUnlessForced() {
        String id = storeStream(2, null);
        Exception e = deleteFailure(service(client(nodeName)), StreamId.decode(id), false);
        assertThat(e, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) e).status(), is(RestStatus.CONFLICT));
        assertThat(StreamIndexTestUtils.metadata(client(), id).status(), is(StreamMetadata.Status.RUNNING));

        // The page count is stored with the final status, so a forced delete of a stream without one cannot find the pages: they stay.
        // SystemIndexStreamDeleter has a TODO for it.
        assertThat(delete(service(client(nodeName)), id, true), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 0);
    }

    // ---- a stream with a stream task ----

    public void testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer stores the final status a moment after the stream task has ended, as the POST's writer does. It is not always
        // CANCELED: the stream may have completed or failed before the cancel reached it.
        Final finalStatus = randomFrom(Final.values());
        AtomicBoolean finalStatusStored = new AtomicBoolean();
        writerFinishesAfterCancel(task, () -> {
            StreamMetadata started = metadata(id);
            StreamIndexTestUtils.index(client(), switch (finalStatus) {
                case COMPLETE -> started.complete(false, 10, 2, 2);
                case FAILED -> started.failed(10, 2, 2, new RuntimeException("test"));
                case CANCELED -> started.canceled(10, 2, 2);
            });
            finalStatusStored.set(true);
        });

        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertThat("the delete waited for the final status", finalStatusStored.get(), is(true));
        assertThat(task.isCancelled(), is(true));
        assertNothingStored(id, 2);
    }

    public void testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = task.streamId().encoded();
        writerFinishesAfterCancel(task, () -> {
            StreamIndexTestUtils.index(client(), started(task.streamId()));
            StreamIndexTestUtils.indexPage(client(), id, 0);
            StreamIndexTestUtils.index(client(), metadata(id).canceled(10, 1, 1));
        });

        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    public void testWaitGivesUpAndDeletesWhenTheHookIsNeverCompleted() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        try (var mockLog = MockLog.capture(DeleteStreamResultsService.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "timeout",
                    DeleteStreamResultsService.class.getCanonicalName(),
                    Level.WARN,
                    "*was not finished by its writer*"
                )
            );
            assertThat(delete(service(client(nodeName), SHORT_WAIT), id, false), is(AcknowledgedResponse.TRUE));
            mockLog.assertAllExpectationsMatched();
        }
        assertThat(task.isCancelled(), is(true));
        // The page count is stored with the final status, so a forced delete of a stream without one cannot find the pages: they stay.
        // SystemIndexStreamDeleter has a TODO for it.
        assertNothingStored(id, 0);
    }

    public void testFailedWriterDeletesWithForce() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer failed: it dropped its final status and completed the hook. The stored status is still RUNNING.
        writerFinishesAfterCancel(task, () -> {});
        try (var mockLog = MockLog.capture(DeleteStreamResultsService.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "no final status",
                    DeleteStreamResultsService.class.getCanonicalName(),
                    Level.WARN,
                    "*has no final status after its writer finished*"
                )
            );
            assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
            mockLog.assertAllExpectationsMatched();
        }
        assertNothingStored(id, 0);
    }

    public void testNothingStoredAfterTheCancelIsAcknowledged() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        writerFinishesAfterCancel(task, () -> {});
        assertThat(delete(service(client(nodeName)), task.streamId().encoded(), false), is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
    }

    public void testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 0, null);
        writerFinishesAfterCancel(task, () -> StreamIndexTestUtils.removeMetadata(client(), id));
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
    }

    public void testTheIndexIsNotReadWhileWaiting() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        AtomicInteger gets = new AtomicInteger();
        Client counting = new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE) {
                    gets.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        };
        // The writer takes a second: a poll every 100 ms would read the index about ten times meanwhile.
        task.addListener(() -> threadPool.schedule(() -> {
            StreamIndexTestUtils.index(client(), metadata(id).canceled(10, 1, 1));
            task.storedFinalStatus().onResponse(null);
        }, TimeValue.timeValueSeconds(1), threadPool.generic()));
        assertThat(delete(service(counting), id, false), is(AcknowledgedResponse.TRUE));
        // One read of the status before the cancel, one after the writer finished.
        assertThat(gets.get(), is(2));
    }

    // ---- failures ----

    public void testFailedReadIsPassedOnAndNothingIsDeleted() {
        String id = storeStream(2, Final.COMPLETE);
        IllegalStateException failure = new IllegalStateException("simulated failure of the read");
        Exception e = deleteFailure(service(failingGets(failure)), StreamId.decode(id), false);
        assertThat(e, equalTo(failure));
        assertThat(StreamIndexTestUtils.metadata(client(), id) == null, is(false));
        // A retry works.
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 2);
    }

    public void testStreamTaskIsNotCancelledWhenTheStatusCannotBeRead() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        IllegalStateException failure = new IllegalStateException("simulated failure of the read");
        assertThat(deleteFailure(service(failingGets(failure)), task.streamId(), false), equalTo(failure));
        assertThat(task.isCancelled(), is(false));
        assertThat(StreamIndexTestUtils.metadata(client(), id) == null, is(false));
    }

    public void testRejectionKeepsItsStatus() {
        String id = storeStream(1, Final.COMPLETE);
        Exception e = deleteFailure(
            service(failingGets(new EsRejectedExecutionException("simulated rejection"))),
            StreamId.decode(id),
            false
        );
        assertThat(ExceptionsHelper.status(e), is(RestStatus.TOO_MANY_REQUESTS));
    }

    public void testUnparsableMetadataFailsTheDeleteAndKeepsTheStream() throws IOException {
        String id = storeStream(1, Final.COMPLETE);
        storeUnknownStatus(id);
        assertThat(deleteFailure(service(client(nodeName)), StreamId.decode(id), false), notNullValue());
        assertThat(rawGet(id).isExists(), is(true));
    }

    public void testUnparsableMetadataAfterTheWriterFinishedFailsTheDelete() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        // The stream task is cancelled while the status is still readable, then the writer stores a status this node does not know.
        writerFinishesAfterCancel(task, () -> {
            try {
                storeUnknownStatus(id);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        assertThat(deleteFailure(service(client(nodeName)), task.streamId(), false), notNullValue());
        assertThat(rawGet(id).isExists(), is(true));
    }

    public void testFailedReadAfterTheWriterFinishedFailsTheDelete() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        AtomicInteger gets = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("simulated failure of the read after the writer finished");
        // The first get is the cancel's read of the status, the second is the one after the writer finished.
        Client client = new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE && gets.incrementAndGet() == 2) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        writerFinishesAfterCancel(task, () -> {});
        assertThat(deleteFailure(service(client), task.streamId(), false), equalTo(failure));
        assertThat(StreamIndexTestUtils.metadata(client(), id) == null, is(false));
    }

    public void testListenerIsCompletedOnce() throws Exception {
        String id = storeStream(2, Final.COMPLETE);
        AtomicInteger completions = new AtomicInteger();
        service(client(nodeName)).deleteStream(StreamId.decode(id), false, ActionListener.running(completions::incrementAndGet));
        assertBusy(() -> assertThat(completions.get(), is(1)));
        assertNothingStored(id, 2);
    }

    // ---- helpers ----

    private enum Final {
        COMPLETE,
        FAILED,
        CANCELED
    }

    /** Replaces the status of a stored stream with one that a newer node could write. */
    private void storeUnknownStatus(String id) throws IOException {
        IndexRequest request = StreamMetadataDocument.indexRequest(metadata(id));
        Map<String, Object> source = XContentHelper.convertToMap(request.source(), false, request.getContentType()).v2();
        source.put(EsqlStreamResultsIndexDescriptor.STREAM_STATUS, "FROM_A_NEWER_NODE");
        client().index(request.source(source)).actionGet();
    }

    private GetResponse rawGet(String id) {
        return client().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, id).setRouting(id).get();
    }

    /**
     * What the POST's writer does after the stream task has ended: a moment later it stores what it has, and when that is acknowledged
     * the hook of the task is completed. {@code stores} runs on another thread.
     */
    private void writerFinishesAfterCancel(EsqlStreamQueryRequestTask task, Runnable stores) {
        task.addListener(() -> threadPool.schedule(() -> {
            stores.run();
            task.storedFinalStatus().onResponse(null);
        }, TimeValue.timeValueMillis(200), threadPool.generic()));
    }

    private StreamId streamId() {
        return StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong()));
    }

    private static StreamMetadata started(StreamId id) {
        return started(id, Instant.now().plusSeconds(3600));
    }

    private static StreamMetadata started(StreamId id, Instant expiration) {
        return StreamMetadata.started(
            id.encoded(),
            id.taskId(),
            expiration,
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("n", "long", null)),
            Map.of(),
            List.of()
        );
    }

    private StreamMetadata metadata(String id) {
        return StreamIndexTestUtils.metadata(client(), id);
    }

    private String storeStream(int pages, Final status) {
        return storeStream(pages, status, Instant.now().plusSeconds(3600));
    }

    private String storeStream(int pages, Final status, Instant expiration) {
        return store(started(streamId(), expiration), pages, status);
    }

    private String storeStream(EsqlStreamQueryRequestTask task, int pages, Final status) {
        return store(started(task.streamId()), pages, status);
    }

    /** Stores a stream as the writer does: the pages, then the metadata, with the final status if there is one. */
    private String store(StreamMetadata started, int pages, Final status) {
        String id = started.streamId();
        StreamIndexTestUtils.index(client(), started);
        for (int seq = 0; seq < pages; seq++) {
            StreamIndexTestUtils.indexPage(client(), id, seq);
        }
        if (status != null) {
            StreamIndexTestUtils.index(client(), switch (status) {
                case COMPLETE -> started.complete(false, 10, pages, pages);
                case FAILED -> started.failed(10, pages, pages, new RuntimeException("test"));
                case CANCELED -> started.canceled(10, pages, pages);
            });
        }
        return id;
    }

    private void assertNothingStored(String id, int maxPages) {
        assertThat(StreamIndexTestUtils.metadata(client(), id), nullValue());
        for (int seq = 0; seq < maxPages; seq++) {
            assertThat("page " + seq, StreamIndexTestUtils.pageExists(client(), id, seq), is(false));
        }
    }

    private static void assertNotFound(StreamId id, Exception e) {
        assertThat(e, instanceOf(ResourceNotFoundException.class));
        assertThat(e.getMessage(), equalTo(id.encoded()));
    }

    private DeleteStreamResultsService service(Client client) {
        return service(client, TimeValue.timeValueSeconds(30));
    }

    private DeleteStreamResultsService service(Client client, TimeValue finalStatusTimeout) {
        ProjectResolver projectResolver = internalCluster().getInstance(ProjectResolver.class, nodeName);
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            taskManager,
            client,
            projectResolver,
            threadPool,
            finalStatusTimeout
        );
    }

    private AcknowledgedResponse delete(DeleteStreamResultsService service, String id, boolean forceRunning) {
        return safeAwait(l -> service.deleteStream(StreamId.decode(id), forceRunning, l));
    }

    private Exception deleteFailure(DeleteStreamResultsService service, StreamId id, boolean forceRunning) {
        return safeAwaitFailure(AcknowledgedResponse.class, l -> service.deleteStream(id, forceRunning, l));
    }

    /** A client of the node whose gets fail, which is what the service and the cancel read the stored stream with. */
    private Client failingGets(Exception failure) {
        return new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    /** Registers the stream task of a stream: it ends shortly after it is cancelled, on another thread, as a stream task does. */
    private EsqlStreamQueryRequestTask registerStreamTask() {
        CancellableTask task = (CancellableTask) taskManager.register("transport", EsqlStreamQueryAction.NAME, new TaskAwareRequest() {
            @Override
            public void setParentTask(TaskId taskId) {}

            @Override
            public void setRequestId(long requestId) {}

            @Override
            public TaskId getParentTask() {
                return TaskId.EMPTY_TASK_ID;
            }

            @Override
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                return new EsqlStreamQueryRequestTask(
                    "a stream task of a test",
                    id,
                    type,
                    action,
                    parentTaskId,
                    headers,
                    null,
                    StreamId.newStreamId(new TaskId(nodeId, id))
                );
            }
        });
        task.addListener(() -> threadPool.generic().execute(() -> taskManager.unregister(task)));
        cleanups.add(() -> {
            if (taskManager.getTask(task.getId()) == task) {
                taskManager.unregister(task);
            }
        });
        return (EsqlStreamQueryRequestTask) task;
    }
}
