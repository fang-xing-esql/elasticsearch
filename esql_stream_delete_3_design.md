# Design: delete a stored stream

Branch `stream-delete-4-delete-stored-streams`, on `main`. Test plan: `esql_stream_delete_3_test_plan.md`.

`DeleteStreamResultsService` deletes a stored stream. If the stream has a running stream task, it cancels the task, waits until the writer has stored the final status, and then deletes. The wait is a callback from the writer, not a poll of the index.

## Flow

The transport action (a later PR) finds the node, and the service runs on that node:

```
transport action (later PR)
  decode the stream id                    malformed -> 404
  the node in the id is this node         -> run the service here
  the node in the id has left             -> run the service here with forceRunning=true
  otherwise                               -> forward the request to the node in the id

DeleteStreamResultsService (this PR)
  stream task of this stream on this node?
    no  -> read the metadata
             none -> 404
             some -> SystemIndexStreamDeleter.delete(metadata, forceRunning)
    yes -> CancelStreamTaskService.cancel(id)
             true  -> wait for the task's storedFinalStatus (30 s, else 409), read the metadata once, delete
             false -> as "no" (the stream has a final status already, or the task ended on its own)
```

The service only looks at the local task manager and matches the task by the whole stream id. Run on the wrong node it would find no task and cancel nothing, so the routing has to come first.

**The caller is not checked.** Nothing calls the service yet, and `CancelStreamTaskService` has the same restriction. The ownership check and the `RBACEngine` change come in a later PR.

## Why it waits for the writer

`main`'s cancel ends the stream task and writes nothing. The writer stores the final status (`CANCELED`) a moment later, as an `INDEX` of the metadata document. A delete in that window would be undone by that row, and `SystemIndexStreamDeleter` refuses a `RUNNING` stream anyway.

The writer knows when its last bulk is acknowledged (after every copy has it), but nothing exposed it. This PR adds a hook:

| Where | What |
| :---- | :---- |
| `SystemIndexStreamWriter.onFinished(listener)` | Called when the final status bulk is acknowledged, or with the failure if the writer failed |
| `EsqlStreamQueryRequestTask.storedFinalStatus()` | A `SubscribableListener<Void>`: completes when nothing more will be stored for the stream |
| `EsqlStreamResponseListener` | Completes it from the writer's `onFinished`, at once when no writer is created (`store: none`, or a stored read), and in `onFailure` when the stream never started |
| `RestEsqlStreamQueryAction`, `EsqlStreamQueryRequest` | Create it and give it to the task (in `createTask`) and to the response listener. The writer is created lazily, after the task, so it cannot be passed to the task directly. The `ResultStream` record is left alone |

The writer completes the hook on its own thread, in the thread context of the POST. The service restores the context of the delete's caller before it goes on.

After the hook the service reads the metadata once:

- final status: delete;
- still `RUNNING`: the writer failed and dropped its final status. Log a `WARN` and delete with `forceRunning`, because nothing more will be written;
- nothing stored: acknowledged, because the cancel was what the caller asked for.

## Decisions

| Question | Decision | Why |
| :---- | :---- | :---- |
| `RUNNING`, no stream task | `409` unless `forceRunning` | The stream task may have ended on its own while its writer still writes, and the final row would bring the metadata back. A retry works once the final status is stored. The node-gone case passes `true` |
| The writer does not finish in 30 s | `409`, nothing deleted | A late final row would bring the metadata back without its pages. The caller can retry. If the writer never finishes, a retry answers `409` again unless it passes `forceRunning` |
| Page failures after the metadata is gone | Passed on as `500`, as `main`'s deleter does | The retry answers `404`. Acknowledging instead changes the deleter's contract, so it would be its own change |
| Failures | Passed on, a not-found becomes `ResourceNotFoundException(id)`. Only `5xx` failures are logged (`WARN`) | The async delete turns every failure into `404`, which says the result is gone while it may not be |

## Known limits

- **A realtime get can be answered by a replica that is behind.** For a stream without a stream task the single read can show `RUNNING` while the primary has a final status: a spurious `409`, nothing deleted, a retry works (tested). With `forceRunning` it would give a page count that is too small and leave pages, so `forceRunning` is only for a node that has left, where the replicas have converged. After a cancel the read follows the acknowledged final bulk, so it is not affected.
- **A forced delete of a stream with no final status leaves its pages.** The page count is stored with the final status (the deleter's TODO).
- **A stream task that ended on its own may still be writing.** A delete then answers `409`. No cancel happened, so there is nothing to wait for. Not reproduced.
- **A stream that ends without terminating its writer** makes the delete wait 30 s and answer `409`. Complete and cancel are tested with a real POST. Fail, `store: none`, never started, and the store failure at the limit are not. The last is `UNVERIFIED`: that path cancels the subscription and calls no `mark...`, but the failed writer completes the hook through `reportFailure`.

## Open questions

- Should a page failure after the metadata was deleted be acknowledged and logged? The stream is gone for every reader.
- The hook adds about 70 lines in `EsqlStreamResponseListener` and its neighbors. If the review is too heavy, it can move to its own PR, with this one polling the metadata until then.
