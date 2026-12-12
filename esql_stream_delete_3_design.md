# Design: delete a stored stream and wait for its final status

Branch `stream-delete-4-delete-stored-streams`, on `main`. It deletes a stored stream. If the stream still has a running stream task, it cancels the task first, waits until the writer has stored the final status (the writer stores `CANCELED` a moment after the task ends), and only then deletes. The wait is a callback from the writer, not a poll of the index. Test plan: `esql_stream_delete_3_test_plan.md`.

## The flow, and which part is in this PR

```
transport action (a later PR)             any node
  decode the stream id                    malformed -> 404
  the node in the id is this node         -> run the service here
  the node in the id has left             -> run the service here with forceRunning=true
  otherwise                               -> forward the request to the node in the id
```

The routing is not in this PR. The service assumes it runs on the node in the stream id: it looks only at the local task manager, and matches the task by the whole stream id, so a task with the same number on another node is never found. Run on the wrong node it would find no task, cancel nothing, and answer `409` for a `RUNNING` stream. That is why the routing comes first.

`DeleteStreamResultsService.deleteStream(streamId, forceRunning, listener)` is this PR. It puts together things that are on `main` and one hook this PR adds on the POST side:

```
stream task of this stream on this node?
  no  -> SystemIndexStreamReader.getStreamMetadata
           none -> 404
           some -> SystemIndexStreamDeleter.delete(metadata, forceRunning)
  yes -> CancelStreamTaskService.cancel(id)
           true  -> wait for task.storedFinalStatus (30 s, else 409), read the metadata once, then delete
           false -> as "no" (the stream has a final status already, or the task ended on its own)
```

Nothing calls the service yet, so the delete changes no behavior. **The caller is not checked.** `CancelStreamTaskService` has the same restriction, and the ownership check comes in front of both in a later PR.

## The wait for the final status

`main`'s cancel ends the stream task and writes nothing. The writer stores `CANCELED` itself, a moment after the task ended, as an `INDEX` of the metadata document. A delete in that window would be undone by that row, and `SystemIndexStreamDeleter` would refuse the `RUNNING` stream anyway. The delete must wait until that last write is stored.

### The hook

The writer knows when its last bulk is acknowledged: `EscfBulkWriter.finish` completes once every bulk has settled, and a bulk is acknowledged after both copies have it. Nothing exposes that today. This PR adds:

| Where | What |
| :---- | :---- |
| `SystemIndexStreamWriter` | `onFinished(listener)`. Completed by the callback of `terminate`'s `writer.finish(...)`: success when the final bulk is acknowledged, failure if the writer failed. Nothing more is written after it |
| `EsqlStreamQueryRequestTask` | Holds a `SubscribableListener<Void>` and exposes `onFinalStatusStored(listener)`. The existing constructor creates its own, so code that registers a stream task is not affected |
| `EsqlStreamResponseListener` | Completes the task's listener: from the writer's `onFinished` when it created a writer; at once when it creates none (`store: none`, or the read of a stored stream); and in `onFailure` when the stream never started, so no writer will ever exist |
| `RestEsqlStreamQueryAction`, `EsqlStreamQueryRequest` | Create the hook object and hand it to the request, which gives it to the task in `createTask`, and to the response listener. The writer is created lazily in a callback, after the task exists, so it cannot be passed to the task directly. The `ResultStream` record is not extended: that would touch the read of a stored stream and every test that builds one |

### In the service

After a cancel the service waits on the task's listener with a timeout, then reads the metadata **once**:

- final status: a normal delete (`forceRunning=false`);
- still `RUNNING`: the writer finished without storing a final status, because it failed. Log at `WARN` and delete with `force`: nothing more will be written, so nothing can bring the metadata back;
- nothing stored: acknowledged, because the delete cancelled the stream task. That covers a stream task that stored nothing, and another delete that won.

The timeout (30 s) is a safety net, not the normal path. A stream that ends without ever terminating its writer never completes the hook. **On timeout the delete fails with a `409` and deletes nothing.** The writer has not finished, so its final row, an `INDEX` of the metadata document, could arrive after the delete and bring the metadata back without its pages. The caller can retry. The trade-off: if the writer never finishes, a retry finds no stream task and a `RUNNING` stream, and answers `409` again unless it passes `forceRunning`.

### What this removes compared with polling

No poll loop, poll interval, or `metadataSeen` flag. No retry for a read that finds no started shard while the writer creates the index: the service does not read the index until the writer has finished. The first stream of a cluster can no longer race the read.

## Decisions made here

| Question | Decision | Why |
| :---- | :---- | :---- |
| Where does the hook live? | On the stream task, completed by the response listener | The cancel service finds the task; the response listener owns the writer |
| `RUNNING` stream, no stream task | `409` unless the caller passes `forceRunning` | The stream task may have ended on its own while its writer still writes, and the final row would bring the metadata back. A retry succeeds once the final status is stored. The caller that knows the node of the stream has left passes `true` (the transport action) |
| Page failures after the metadata is gone | Passed on as `500`, as `main`'s deleter does | The retry answers `404`. Acknowledging instead is a change in the deleter's contract, not in this service. Open: see below |
| Timeout | 30 s, constant of the service. The delete fails with `409` and deletes nothing | A guess. Deleting anyway could be undone by a late final row, which leaves a stream with missing pages |
| Failures | Passed on and logged at `WARN`, not-found becomes `ResourceNotFoundException(id)` | The async delete turns every failure into `404`, which says the result is gone while it may not be |

## Known limits

- **A realtime get can be answered by a replica that is behind the primary.** For a stream without a stream task the single read can show `RUNNING` while the primary has a final status: the delete answers a spurious `409`, deletes nothing, and a retry works (tested). With `forceRunning` the same stale read would give a page count that is too small and leave pages behind, so `forceRunning` is only for a node that has left, where the replicas have converged. After a cancel the read is after the writer's final bulk was acknowledged, which is after every copy has it, so it is not affected.
- **Forced delete of a stream with no final status leaves its pages.** The page count is stored with the final status, so without it the deleter has no pages to delete (its own TODO). This is the writer-failed case and the node-gone case.
- **A stream task that ended by itself may still be writing**, and a delete in that window answers `409`, which is the point of `forceRunning=false`. The hook does not help: no cancel happened, so the service does not wait for it. Not reproduced.
- **A path of the response listener that ends a stream without terminating its writer** makes the delete wait for the timeout and fail with `409`. Complete and cancel are tested against a real POST; fail, `store: none`, never started and the store failure at the limit are not yet (the last one is `UNVERIFIED`: the listener cancels its subscription there and calls no `mark...`, but the writer has failed, and `reportFailure` completes the writer's listener with the failure, which completes the hook).

## Risk of the hook

The change is small (about 70 lines of main code) but it is in `EsqlStreamResponseListener`, which is large, and the writer is created lazily. If this review is too heavy, the hook and its tests move to their own PR and the first PR keeps a poll of the metadata, which that PR then replaces.

## Not in this PR

The transport action and routing, and ownership and `RBACEngine`: later PRs.

## Open question

Should a page failure after the metadata was deleted be acknowledged and logged? The stream is gone for every reader. It needs a different result from the deleter, so it would be its own change.
