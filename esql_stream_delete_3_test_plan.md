# Test plan: delete a stored stream and wait for its final status

Design: `esql_stream_delete_3_design.md`. Branch `stream-delete-4-delete-stored-streams`.

`main` already tests the pieces: `CancelStreamTaskServiceTests` and `CancelStreamTaskServiceIT` (which task is cancelled, status reads), `SystemIndexStreamDeleterIT` (both delete steps, batching, `RUNNING` rejected unless forced, page and bulk failures) and `EsqlStreamCancelIT` (the writer stores `CANCELED` after the task ended). This tests how the service puts them together.

All tests are in `DeleteStreamResultsServiceIT`, against the real `.esql-stream-results` index and the real `TaskManager` of one node. The documents of a stream are stored as the writer does (`StreamIndexTestUtils`). A stream task is a registered `EsqlStreamQueryRequestTask` that ends when it is cancelled. The only stand-in is a `FilterClient` whose gets fail, to reach the failure paths.

| Group | Test | Checks |
| :---- | :---- | :---- |
| Which stream | `testUnknownIdIsNotFound` | `404` with the id as message |
| | `testSecondDeleteIsNotFound` | The first delete acknowledges, the second is `404` |
| No stream task | `testStoredStreamIsDeletedWithItsPages` | Completed, failed or cancelled: metadata and pages are gone |
| | `testExpiredStreamIsDeleted` | Expiry is not checked |
| | `testRunningStreamWithoutStreamTaskIsAConflictUnlessForced` | `409` and nothing deleted; with `forceRunning` the metadata is deleted |
| Stream task | `testStreamTaskIsCancelledAndTheFinalStatusIsWaitedFor` | The final status (complete, failed or cancelled, at random) is stored after the task ended; the delete returns only after the write has started, deletes the pages too, and nothing comes back |
| | `testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted` | The writer stores metadata, a page and the final status after the cancel; all of it is deleted |
| | `testWaitGivesUpAndDeletesWhenThereIsNoFinalStatus` | After the timeout the delete logs a `WARN` and deletes. The pages stay, see the known limits |
| | `testNothingStoredAfterTheCancelIsAcknowledged` | A stream task and no stored stream: acknowledged |
| | `testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged` | The metadata disappears while the delete waits: acknowledged |
| Failures | `testFailedReadIsPassedOnAndNothingIsDeleted` | A failing read is passed on unchanged, nothing is deleted, a retry works |
| | `testStreamTaskIsNotCancelledWhenTheStatusCannotBeRead` | The stream task is left running when its status cannot be read |
| | `testRejectionKeepsItsStatus` | A rejected read reaches the caller with status `429`, not `500` |
| | `testUnparsableMetadataFailsTheDeleteAndKeepsTheStream` | A stored status this node does not know (a newer node wrote it) fails the delete, and the stream is kept |
| | `testUnparsableMetadataWhileWaitingFailsTheDelete` | The same while the delete waits for the final status: the listener fails, it does not hang |
| | `testShardNotStartedYetWhileWaitingIsRetried` | A read of the wait that finds no started shard (the index is being created) is retried, and the delete succeeds |
| | `testFailureBeforeTheRetryOfTheWaitIsSentFailsTheDelete` | A throw while setting up a retry of the wait reaches the listener, it does not hang |
| Liveness | `testListenerIsCompletedOnce` | The listener is completed exactly once |

## Not covered here

- Page failures after the metadata is deleted: `SystemIndexStreamDeleterIT` covers the deleter, and the service passes the failure on.
- The final row being the last write of the writer (`testFinalRowIsTheLastWrite`, in the writer's tests).
- Forced delete finding the pages: waits for the deleter's TODO.
- Ownership, routing and HTTP: later PRs.

## Command

```
./gradlew :x-pack:plugin:esql:internalClusterTest --tests org.elasticsearch.xpack.esql.streaming.DeleteStreamResultsServiceIT
```
