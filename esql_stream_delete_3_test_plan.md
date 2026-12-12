# Test plan: delete a stored stream and wait for its final status

Design: `esql_stream_delete_3_design.md`. Branch `stream-delete-4-delete-stored-streams`.

`main` already tests the pieces: `CancelStreamTaskServiceTests` and `CancelStreamTaskServiceIT` (which task is cancelled, status reads), `SystemIndexStreamDeleterIT` (both delete steps, batching, `RUNNING` rejected unless forced, page and bulk failures) and `EsqlStreamCancelIT` (the writer stores `CANCELED` after the task ended). This tests the hook the PR adds and how the service puts the pieces together.

## The hook (POST side)

The writer's `onFinished` and the task's hook are tested where the writer and the POST are tested, against the real index.

| Class | Test | Checks |
| :---- | :---- | :---- |
| `SystemIndexStreamIT` | `testOnFinishedIsCalledWhenTheFinalStatusIsStored` | Complete, failed or canceled (at random): the listener is not done before the mark, and when it is called the final status is stored (read after the acknowledgement, so on every copy). A listener added later is called at once |
| `EsqlStreamCancelIT` | `testStoredFinalStatusIsCompletedWhenTheFinalStatusIsStored` | A real `POST /_query/stream` with the writer's final bulk held: after the cancel the task has ended and the hook is not done; after the bulk is released the hook completes and `CANCELED` is stored |
| | `testStoredFinalStatusIsCompletedWhenTheStreamCompletes` | The same for a stream that completes: the hook completes and `COMPLETE` is stored |

Checked with a mutation: completing the hook as soon as the writer is created, instead of from `onFinished`, fails `testStoredFinalStatusIsCompletedWhenTheFinalStatusIsStored`.

Not written yet: a writer that failed fails the listener (needs a failing bulk), `store: none` completes the hook at once, a stream that fails before it starts completes it from `onFailure`, and the store failure at the limit (`UNVERIFIED`, see the design doc).

## The service

All tests are in `DeleteStreamResultsServiceIT`, against the real `.esql-stream-results` index and the real `TaskManager` of one node. The documents of a stream are stored as the writer does (`StreamIndexTestUtils`). A stream task is a registered `EsqlStreamQueryRequestTask` that ends when it is cancelled. The test completes the task's hook after it stores the final status, as the response listener does. The only stand-in is a `FilterClient` whose gets fail, to reach the failure paths.

| Group | Test | Checks |
| :---- | :---- | :---- |
| Which stream | `testUnknownIdIsNotFound` | `404` with the id as message |
| | `testSecondDeleteIsNotFound` | The first delete acknowledges, the second is `404` |
| No stream task | `testStoredStreamIsDeletedWithItsPages` | Completed, failed or cancelled: metadata and pages are gone |
| | `testExpiredStreamIsDeleted` | Expiry is not checked |
| | `testRunningStreamWithoutStreamTaskIsAConflictUnlessForced` | `409` and nothing deleted; with `forceRunning` the metadata is deleted |
| | `testStaleReplicaGivesAConflictThatARetryFixes` | The replica write of the final status is held, so one copy shows `RUNNING` and the other `COMPLETE` (read per node with `_only_nodes`, which proves the copies disagree). A delete whose read lands on the stale copy answers `409` and deletes nothing. After the write is released, the same delete works |
| Stream task | `testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor` | The final status (complete, failed or cancelled, at random) is stored and then the hook completes, a moment after the task ended. The delete returns only after the hook, deletes the pages too, and nothing comes back |
| | `testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted` | The writer stores metadata, a page and the final status after the cancel; all of it is deleted |
| | `testNothingStoredAfterTheCancelIsAcknowledged` | A stream task that stored nothing (hook completed): acknowledged |
| | `testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged` | The metadata is gone when the service reads it after the hook: acknowledged |
| | `testFailedWriterDeletesWithForce` | The writer finished without a final status (the status is still `RUNNING`): a `WARN`, and the metadata is deleted with `force` |
| | `testWaitGivesUpWithAConflictAndDeletesNothing` | The hook is never completed: after the timeout the delete fails with `409`, the stream task is cancelled, the metadata and pages are kept. After the writer stores its final status, a retry deletes the stream |
| | `testTheIndexIsNotReadWhileWaiting` | The writer takes a second; the service sends exactly two gets, the cancel's read of the status and the read after the hook (a poll every 100 ms would send about ten) |
| Failures | `testFailedReadIsPassedOnAndNothingIsDeleted` | A failing read is passed on unchanged, nothing is deleted, a retry works |
| | `testStreamTaskIsNotCancelledWhenTheStatusCannotBeRead` | The stream task is left running when its status cannot be read |
| | `testRejectionKeepsItsStatus` | A rejected read reaches the caller with status `429`, not `500` |
| | `testUnparsableMetadataFailsTheDeleteAndKeepsTheStream` | A stored status this node does not know (a newer node wrote it) fails the delete, and the stream is kept |
| | `testUnparsableMetadataAfterTheWriterFinishedFailsTheDelete` | The same for the one read after the hook: the listener fails, it does not hang |
| | `testFailedReadAfterTheWriterFinishedFailsTheDelete` | A failing read after the hook is passed on |
| Liveness | `testListenerIsCompletedOnce` | The listener is completed exactly once |

The two tests of the polling retries are gone with the code they tested.

## Not covered here

- Page failures after the metadata is deleted: `SystemIndexStreamDeleterIT` covers the deleter, and the service passes the failure on.
- The final row being the last write of the writer (`testFinalRowIsTheLastWrite`, in the writer's tests): `onFinished` rests on it.
- Forced delete finding the pages: waits for the deleter's TODO.
- Ownership, routing and HTTP: later PRs.

## Commands

```
P=org.elasticsearch.xpack.esql
./gradlew :x-pack:plugin:esql:internalClusterTest --tests $P.streaming.DeleteStreamResultsServiceIT --tests $P.streaming.SystemIndexStreamIT --tests $P.action.EsqlStreamCancelIT
```
