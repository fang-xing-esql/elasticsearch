# Test plan: delete a stored stream and wait for its final status

Design: `esql_stream_delete_3_design.md`. Branch `stream-delete-4-delete-stored-streams`.

`main` already tests the pieces: `CancelStreamTaskServiceTests` and `CancelStreamTaskServiceIT` (which task is cancelled, status reads), `SystemIndexStreamDeleterIT` (both delete steps, batching, `RUNNING` rejected unless forced, page and bulk failures) and `EsqlStreamCancelIT` (the writer stores `CANCELED` after the task ended). This tests the hook the PR adds and how the service puts the pieces together.

## The hook (POST side)

The writer's `onFinished` and the task's hook are tested where the writer and the POST are tested, against the real index.

| Class | Test | Checks |
| :---- | :---- | :---- |
| `SystemIndexStreamIT` | `testOnFinishedCompletesAfterTheFinalStatusIsStored` | For complete, failed and canceled: the listener completes only after the final status is readable on the primary and on the replica (`_only_nodes` read of each copy) |
| | `testOnFinishedFailsWhenTheWriterFailed` | A failing bulk fails the listener, and a second `onFinished` after completion is called at once |
| | `testOnFinishedIsNotCompletedBeforeTheFinalStatus` | Pages appended and no `mark...` yet: the listener is not completed |
| `EsqlStreamCancelIT` | `testTaskHookCompletesAfterCanceledIsStored` | A real `POST /_query/stream` held mid-stream: after the cancel the task's hook completes, and `CANCELED` is stored at that moment |
| | `testTaskHookCompletesForEveryWayAStreamEnds` | Complete, query failure, cancel, store failure at the limit: the hook completes each time |
| | `testTaskHookCompletesWhenNothingIsStored` | `store: none`: the hook completes at once, and a cancel does not wait |
| | `testTaskHookCompletesWhenTheStreamNeverStarts` | The query fails before the first page (the listener's `onFailure` path): the hook completes |

## The service

All tests are in `DeleteStreamResultsServiceIT`, against the real `.esql-stream-results` index and the real `TaskManager` of one node. The documents of a stream are stored as the writer does (`StreamIndexTestUtils`). A stream task is a registered `EsqlStreamQueryRequestTask` that ends when it is cancelled. The test completes the task's hook after it stores the final status, as the response listener does. The only stand-in is a `FilterClient` whose gets fail, to reach the failure paths.

| Group | Test | Checks |
| :---- | :---- | :---- |
| Which stream | `testUnknownIdIsNotFound` | `404` with the id as message |
| | `testSecondDeleteIsNotFound` | The first delete acknowledges, the second is `404` |
| No stream task | `testStoredStreamIsDeletedWithItsPages` | Completed, failed or cancelled: metadata and pages are gone |
| | `testExpiredStreamIsDeleted` | Expiry is not checked |
| | `testRunningStreamWithoutStreamTaskIsAConflictUnlessForced` | `409` and nothing deleted; with `forceRunning` the metadata is deleted |
| Stream task | `testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor` | The final status (complete, failed or cancelled, at random) is stored and then the hook completes, a moment after the task ended. The delete returns only after the hook, deletes the pages too, and nothing comes back |
| | `testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted` | The writer stores metadata, a page and the final status after the cancel; all of it is deleted |
| | `testNothingStoredAfterTheCancelIsAcknowledged` | A stream task that stored nothing (hook completed): acknowledged |
| | `testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged` | The metadata is gone when the service reads it after the hook: acknowledged |
| | `testFailedWriterDeletesWithForce` | The hook fails and the status is still `RUNNING`: a `WARN`, and the metadata is deleted with `force` |
| | `testWaitGivesUpAndDeletesWhenTheHookIsNeverCompleted` | After the timeout the delete logs a `WARN` and deletes with `force`. The pages stay, see the known limits |
| | `testNoPollingOfTheIndexWhileWaiting` | While the hook is not completed the service sends no get to the index (the `FilterClient` counts gets) |
| Failures | `testFailedReadIsPassedOnAndNothingIsDeleted` | A failing read is passed on unchanged, nothing is deleted, a retry works |
| | `testStreamTaskIsNotCancelledWhenTheStatusCannotBeRead` | The stream task is left running when its status cannot be read |
| | `testRejectionKeepsItsStatus` | A rejected read reaches the caller with status `429`, not `500` |
| | `testUnparsableMetadataFailsTheDeleteAndKeepsTheStream` | A stored status this node does not know (a newer node wrote it) fails the delete, and the stream is kept |
| | `testUnparsableMetadataAfterTheHookFailsTheDelete` | The same for the one read after the hook: the listener fails, it does not hang |
| | `testFailureOfTheReadAfterTheHookFailsTheDelete` | A failing read after the hook is passed on |
| Liveness | `testListenerIsCompletedOnce` | The listener is completed exactly once |

Tests that go with the polling (`testShardNotStartedYetWhileWaitingIsRetried`, `testFailureBeforeTheRetryOfTheWaitIsSentFailsTheDelete`) are removed: the code they test is gone.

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
