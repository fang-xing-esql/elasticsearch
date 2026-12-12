# Test plan: delete a stored stream

Design: `esql_stream_delete_3_design.md`. Branch `stream-delete-4-delete-stored-streams`.

`main` already tests the cancel (`CancelStreamTaskServiceTests`, `CancelStreamTaskServiceIT`, `EsqlStreamCancelIT`) and the deletion of the documents (`SystemIndexStreamDeleterIT`). This tests the hook the PR adds and how the service puts the pieces together. Everything runs against the real `.esql-stream-results` index.

## The hook

| Class | Test | Checks |
| :---- | :---- | :---- |
| `SystemIndexStreamIT` | `testOnFinishedIsCalledWhenTheFinalStatusIsStored` | Complete, failed or canceled (at random): not called before the mark; when called, the final status is stored. A late listener is called at once |
| `EsqlStreamCancelIT` | `testStoredFinalStatusIsCompletedWhenTheFinalStatusIsStored` | A real POST with the writer's final bulk held: after the cancel the task has ended and the hook is not done. After the release the hook completes and `CANCELED` is stored |
| | `testStoredFinalStatusIsCompletedWhenTheStreamCompletes` | The same for a stream that completes |

Mutation check: completing the hook as soon as the writer is created fails the first `EsqlStreamCancelIT` test.

Not written: a failed writer fails the listener, `store: none`, a stream that fails before it starts, and the store failure at the limit.

## The service (`DeleteStreamResultsServiceIT`)

One node, the real `TaskManager`. A stream task is a registered `EsqlStreamQueryRequestTask` that ends when cancelled, and the test completes its hook after storing the final status, as the response listener does. Stand-ins: a `FilterClient` that fails or counts gets, and held replica writes (`MockTransportService`).

| Group | Test | Checks |
| :---- | :---- | :---- |
| Which stream | `testUnknownIdIsNotFound`, `testSecondDeleteIsNotFound` | `404` with the id; the second delete is `404` |
| No stream task | `testStoredStreamIsDeletedWithItsPages` | Complete, failed or canceled: metadata and pages are gone |
| | `testExpiredStreamIsDeleted` | Expiry is not checked |
| | `testRunningStreamWithoutStreamTaskIsAConflictUnlessForced` | `409`, nothing deleted; with `forceRunning` the metadata is deleted |
| | `testStaleReplicaGivesAConflictThatARetryFixes` | With the replica write held, one copy shows `RUNNING` and the other `COMPLETE` (read per node with `_only_nodes`). A delete that reads the stale copy answers `409` and deletes nothing; after the release it works |
| Stream task | `testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor` | The final status (any of the three) is stored, then the hook completes. The delete returns only after that, and deletes the pages |
| | `testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted` | The writer stores metadata, a page and the final status after the cancel: all deleted |
| | `testNothingStoredAfterTheCancelIsAcknowledged` | A stream task that stored nothing: acknowledged |
| | `testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged` | The metadata is gone after the hook: acknowledged |
| | `testFailedWriterDeletesWithForce` | The hook completes with the status still `RUNNING`: a `WARN`, deleted with `forceRunning` |
| | `testWaitGivesUpWithAConflictAndDeletesNothing` | The hook never completes: `409` after the timeout, the task is cancelled, metadata and pages kept. After the final status is stored a retry deletes |
| | `testDeleteContinuesInTheContextOfTheCallerAfterTheWriterFinished` | The hook is completed on another thread in another thread context (the POST's): the caller's listener still runs in the caller's context |
| | `testTheIndexIsNotReadWhileWaiting` | Exactly two gets while the writer takes a second: the cancel's and the one after the hook |
| Failures | `testFailedReadIsPassedOnAndNothingIsDeleted` | The failure is passed on, nothing is deleted, a retry works |
| | `testStreamTaskIsNotCancelledWhenTheStatusCannotBeRead` | The task keeps running |
| | `testRejectionKeepsItsStatus` | A rejected read is `429`, not `500` |
| | `testUnparsableMetadataFailsTheDeleteAndKeepsTheStream` | A status written by a newer node fails the delete, the stream is kept |
| | `testUnparsableMetadataAfterTheWriterFinishedFailsTheDelete`, `testFailedReadAfterTheWriterFinishedFailsTheDelete` | The same for the read after the hook: the listener fails, it does not hang |
| Liveness | `testListenerIsCompletedOnce` | Completed exactly once |

## Not covered

- Page failures after the metadata is deleted: `SystemIndexStreamDeleterIT` covers the deleter.
- That the final status row is the writer's last write, which `onFinished` rests on: a test for the writer, not written yet.
- Forced delete finding the pages: waits for the deleter's TODO.
- Ownership, routing and HTTP: later PRs.

## Commands

```
P=org.elasticsearch.xpack.esql
./gradlew :x-pack:plugin:esql:internalClusterTest --tests $P.streaming.DeleteStreamResultsServiceIT --tests $P.streaming.SystemIndexStreamIT --tests $P.action.EsqlStreamCancelIT
```
