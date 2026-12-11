# Design: delete a stored stream and wait for its final status

Branch `stream-delete-4-delete-stored-streams`, on `main`. It deletes a stored stream. If the stream still has a running stream task, it cancels the task first, then waits until the stored status is no longer `RUNNING` (the writer stores `CANCELED` a moment after the task ends), and only then deletes. The cancel and the delete are one change because the service is about 220 lines and neither half is useful alone. Test plan: `esql_stream_delete_3_test_plan.md`.

## What it does

`DeleteStreamResultsService.deleteStream(streamId, forceRunning, listener)` puts together three things that are already on `main`:

```
CancelStreamTaskService.cancel(id)        -> true: a stream task was cancelled and has ended
  true  -> wait for the final status, then SystemIndexStreamDeleter.delete
  false -> SystemIndexStreamReader.getStreamMetadata
             none -> 404
             some -> SystemIndexStreamDeleter.delete(metadata, forceRunning)
```

Nothing calls the service: no action registers it, so this PR changes no behavior. **The caller is not checked.** `CancelStreamTaskService` has the same restriction, and the ownership check comes in front of both in a later PR.

## The wait for the final status

`main`'s cancel ends the stream task and writes nothing. The writer stores `CANCELED` itself, a moment after the task ended, as an `INDEX` of the metadata document. A delete in that window would be undone by that row, and `SystemIndexStreamDeleter` would refuse the `RUNNING` stream anyway. So after a cancel the delete reads the metadata until the status is not `RUNNING`, polling every 100 ms for at most 30 seconds, then deletes.

- **Timeout:** the delete logs at `WARN` and deletes with `force`, because a writer that failed never stores a final status.
- **Metadata not stored yet:** the cancel is not preceded by a read, so the wait finds out. Nothing stored by the timeout is acknowledged; a read that finds no shard while the writer creates the index is retried.
- **Metadata gone while waiting:** another delete won. This one is acknowledged, because it cancelled the stream task.

## Decisions made here

| Question | Decision | Why |
| :---- | :---- | :---- |
| `RUNNING` stream, no stream task | `409` unless the caller passes `forceRunning` | The stream task may have ended on its own while its writer still writes, and the final row would bring the metadata back. A retry succeeds once the final status is stored. The caller that knows the node of the stream has left passes `true` (the transport action) |
| Page failures after the metadata is gone | Passed on as `500`, as `main`'s deleter does | The retry answers `404`. Acknowledging instead is a change in the deleter's contract, not in this service. Open: see below |
| Timeout | 30 s, constants of the service | A guess. It is how long a delete hangs when the writer failed |
| Failures | Passed on and logged at `WARN`, not-found becomes `ResourceNotFoundException(id)` | The async delete turns every failure into `404`, which says the result is gone while it may not be |

## Known limits

- **Forced delete of a stream with no final status leaves its pages.** The page count is stored with the final status, so without it the deleter has no pages to delete (its own TODO). This is the timeout case and the node-gone case.
- **A stream task that ended by itself may still be writing**, and a delete in that window answers `409`, which is the point of `forceRunning=false`. Not reproduced.
- **A delete that loses to another one before its first read waits for the timeout.** The second cannot tell "removed" from "not stored yet".

## Not in this PR

The transport action and routing, and ownership and `RBACEngine`: later PRs.

## Open question

Should a page failure after the metadata was deleted be acknowledged and logged? The stream is gone for every reader. It needs a different result from the deleter, so it would be its own change.
