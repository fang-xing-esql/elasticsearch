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
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.transport.MockTransportService;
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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * {@link DeleteStreamResultsService} against the real stream index and the real {@link TaskManager} of one node. The documents of a
 * stream are stored directly, and the stream tasks are registered tasks that end when cancelled. The cancel and the deletion of the
 * documents are tested in {@code CancelStreamTaskServiceIT} and {@code SystemIndexStreamDeleterIT}: this tests how the service puts
 * them together.
 */
public class DeleteStreamResultsServiceIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue SHORT_WAIT = TimeValue.timeValueMillis(300);

    private String nodeName;
    private String nodeId;
    private ThreadPool threadPool;
    private TaskManager taskManager;
    private final List<Runnable> cleanups = new ArrayList<>();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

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

        // The page count is stored with the final status, so the pages of a forced delete stay. SystemIndexStreamDeleter has a TODO.
        assertThat(delete(service(client(nodeName)), id, true), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 0);
    }

    // ---- a stream with a stream task ----

    public void testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The stream may have completed or failed before the cancel reached it, so the final status is not always CANCELED.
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

    public void testWaitGivesUpWithAConflictAndDeletesNothing() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        Exception e = deleteFailure(service(client(nodeName), SHORT_WAIT), task.streamId(), false);
        assertThat(e, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) e).status(), is(RestStatus.CONFLICT));
        assertThat(task.isCancelled(), is(true));
        assertThat(metadata(id).status(), is(StreamMetadata.Status.RUNNING));
        assertThat(StreamIndexTestUtils.pageExists(client(), id, 0), is(true));
        // The writer finishes late. A retry finds no stream task and a stream that is final now, and deletes it.
        StreamIndexTestUtils.index(client(), metadata(id).canceled(10, 2, 2));
        assertThat(delete(service(client(nodeName)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 2);
    }

    public void testFailedWriterDeletesWithForce() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer failed: it completed the hook without a final status.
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

    public void testDeleteContinuesInTheContextOfTheCallerAfterTheWriterFinished() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        ThreadContext threadContext = threadPool.getThreadContext();
        String header = "x-test-who";
        // The writer completes the hook on its own thread, in the context of the POST.
        task.addListener(() -> {
            Thread writer = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader(header, "the POST");
                    StreamIndexTestUtils.index(client(), metadata(id).canceled(10, 1, 1));
                    task.storedFinalStatus().onResponse(null);
                }
            });
            writer.start();
        });
        PlainActionFuture<String> seen = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(header, "the caller of the delete");
            service(client(nodeName)).deleteStream(
                task.streamId(),
                false,
                ActionListener.wrap(r -> seen.onResponse(threadContext.getHeader(header)), seen::onFailure)
            );
        }
        assertThat(seen.get(30, TimeUnit.SECONDS), equalTo("the caller of the delete"));
        assertNothingStored(id, 1);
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
        // The writer takes a second, in which a poll every 100 ms would read the index about ten times.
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
        // The writer stores a status this node does not know.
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
        // The first get is the cancel's, the second is the one after the writer finished.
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

    /**
     * A realtime get can be answered by a replica that does not have the final status yet. For a stream without a stream task that is a
     * spurious {@code 409}: nothing is deleted, and a retry works once the replica has caught up.
     */
    public void testStaleReplicaGivesAConflictThatARetryFixes() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        String id = storeStream(1, null);
        ensureGreen(INDEX);
        List<CheckedRunnable<Exception>> held = holdTheNextReplicaWriteToTheStreamIndex();
        Thread writer = new Thread(() -> StreamIndexTestUtils.index(client(), metadata(id).complete(false, 10, 1, 1)));
        writer.start();
        try {
            assertBusy(() -> {
                synchronized (held) {
                    assertThat("the replica write of the final status is held", held.size(), is(1));
                }
            });
            // The copies disagree: one still answers RUNNING.
            String staleNode = null;
            for (String name : internalCluster().getNodeNames()) {
                String node = internalCluster().getInstance(ClusterService.class, name).localNode().getId();
                StreamMetadata onNode = metadataOn(node, id);
                if (onNode != null && onNode.status() == StreamMetadata.Status.RUNNING) {
                    staleNode = node;
                }
            }
            assertThat("a copy still shows RUNNING while the final status is on the other", staleNode, notNullValue());

            Exception e = deleteFailure(service(readsOnNode(staleNode)), StreamId.decode(id), false);
            assertThat(e, instanceOf(ElasticsearchStatusException.class));
            assertThat(((ElasticsearchStatusException) e).status(), is(RestStatus.CONFLICT));
            assertThat(StreamIndexTestUtils.pageExists(client(), id, 0), is(true));
        } finally {
            synchronized (held) {
                for (CheckedRunnable<Exception> write : held) {
                    write.run();
                }
                held.clear();
            }
            writer.join();
            clearAllTransportRules();
        }
        // The replica has the final status now: the same delete works.
        assertThat(delete(service(readsOnNode(null)), id, false), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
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

    /** What the POST's writer does after a cancel: a moment later it stores what it has, then completes the task's hook. */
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

    /** Holds the next write to a replica of the stream index until the test runs it. */
    private List<CheckedRunnable<Exception>> holdTheNextReplicaWriteToTheStreamIndex() {
        List<CheckedRunnable<Exception>> held = new ArrayList<>();
        AtomicBoolean taken = new AtomicBoolean();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[r]", (handler, request, channel, task) -> {
                    boolean toTheStreamIndex = request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(INDEX);
                    if (toTheStreamIndex && taken.compareAndSet(false, true)) {
                        synchronized (held) {
                            held.add(() -> handler.messageReceived(request, channel, task));
                        }
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }
        return held;
    }

    private void clearAllTransportRules() {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
    }

    /** The stored metadata as the copy on this node shows it, or {@code null} when the node has no copy. */
    private StreamMetadata metadataOn(String nodeId, String id) {
        try {
            GetResponse response = client().prepareGet(INDEX, id).setRouting(id).setPreference("_only_nodes:" + nodeId).get();
            return response.isExists() ? StreamMetadataDocument.fromSource(response.getSourceAsMap()) : null;
        } catch (NoShardAvailableActionException | IllegalArgumentException e) {
            // the node has no copy of the shard
            return null;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A client of the node whose gets are answered by the copy on the given node, or by any copy when it is {@code null}. */
    private Client readsOnNode(String nodeId) {
        return new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (nodeId != null && action == TransportGetAction.TYPE) {
                    ((GetRequest) request).preference("_only_nodes:" + nodeId);
                }
                super.doExecute(action, request, listener);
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
