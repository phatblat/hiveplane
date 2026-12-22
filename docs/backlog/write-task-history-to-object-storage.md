# Write task history to object storage

## Problem

Nothing writes a task's history. An Agent accepts `historyConfig` (`backend`, `root`, `credentialsSecret`, `ttl`, `recoveryMode`), the operator reads history records to build a restarted task's recovery context, summarise finished tasks and expire old records, and `hivectl history list` and `get` read them. But the proxy does not depend on `hiveplane-history`, `TaskRuntime::finalize_active_record` is an empty function, and a comment in `task_runtime.rs` says history capture is deferred "pending a ctrl stream contract that can carry task content".

So an S3 bucket configured for an Agent stays empty, `hivectl history list` returns nothing, the hosted API has no task history to show, and a task restarted after its pod is lost starts with no context whichever `recoveryMode` is set. The `/history` scratch volume the operator mounts into every agent pod is never written either.

## Outcome

- A finished task attempt leaves one `HistoryRecord` in the Agent's configured store, under the task's existing prefix (`<namespace>/<agent>/<task>/`), for the `local` backend and for `s3` against an S3-compatible store such as Garage.
- The record holds the attempt's messages and tool calls for the `openai`, `anthropic` and `omp` routes, plus the summary entry the operator's reporting already expects.
- `hivectl history list` and `hivectl history get` show the record, and a task restarted with `recoveryMode: resume` sends the earlier messages on its first request.
- Recording a pi-native response does not hold the stream in memory, and a request near the 128 MiB body limit is recorded without a second full copy of the body.

## Notes

- The S3 credentials Secret is already defined: keys `access-key-id`, `secret-access-key`, `region`, `endpoint-url` and `allow-http` (`crates/hiveplane-operator/src/ttl_cleanup.rs`). The proxy would need them too; today only the cleanup Job reads them.
- For the `omp` route, the request's messages are in `context.messages` and the response's final message is in the `done` event. Each streamed event repeats the message so far, so only the terminal event is worth keeping.
- The agent container shares the `/history` volume with the proxy, so a `local` record can be read and altered by the agent it describes. `s3` does not have that problem.
- A record holds raw prompts and completions. `safety.redactionMode` has no implementation, so nothing is removed before a record is stored.
- Upstream's comment suggests it meant to carry task content over the ctrl stream. Writing from the proxy straight to the store is simpler and matches where the operator and CLI already read; which to do is this item's design question.
