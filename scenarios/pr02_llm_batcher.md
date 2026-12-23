# PR-02: LLM inference batcher and KV cache scheduler

A pull request raises the batch size from 1 to 32. The benchmark reuses a system prompt and reports more than twice the output rate. The tests pass. Should the team ship it for interactive traffic?

Review the change, write acceptance checks against `ObservableTelemetry`, then fix the scheduler. Keep the request and stream interfaces intact.

## Serving contract

- `TTFT` requires a 99th percentile time to first token of at most 40 ms for prompts of up to 64 tokens. Measure from client arrival, including queue time.
- `Progress` requires a 99th percentile gap of at most 20 ms between consecutive tokens in the same stream. No request may stall past the drain limit.
- `Throughput` requires at least 2,000 output tokens per second on the development workload and 5,000 on each loaded workload.
- `OOM` requires zero failed allocations, even if a retry succeeds. Never exceed the device block budget.
- `LeakCheck` requires the scheduler to return every block by the end of the run.
- `OutputIntegrity` requires the exact token sequence through the first end-of-sequence token or `max_tokens`, whichever comes first. If the client cancels, the output must match the corresponding prefix. A cancel must not change another client's response. If a stream finishes at or before `cancel_ms`, it counts as complete.

The grader uses nearest-rank percentiles. The CLI prints `short_prompt_ttft_p99_ms` as `short`. Only that value determines the `TTFT` verdict. The telemetry record and JSON replay also include `ttft_p99_ms` across all prompt lengths. Both metrics use streams that emitted at least one token. Throughput counts output delivered before a client cancels. It excludes prompt processing and replay from the numerator.

## Run the scenario

From the repository root, run `uv run python -m engine.pr02_llm_batcher.grader` with Python 3.14 or later. The grader needs no GPU, network access or model weights.

The CPU kernel stores a rolling state per token in blocks of 16 tokens. Each decode step reads the current state and attends to the prompt. The kernel decides whether to emit `EOS_TOKEN` at that step. The scheduler receives `max_tokens`, not the final output length.

The server charges one virtual millisecond per launch plus one millisecond per 64 uncached prefill or replay tokens. Each ready stream can advance by one output token per decode batch. The server polls arrivals and cancel requests between steps. It checks cancel deadlines again after prefill and before emitting tokens. It stops after 10,000 iterations if requests remain stuck. These timings model contention. They do not measure GPU performance.

## Evaluator notes

Give the blind reviewer only the directory created by `engine.pr02_llm_batcher.starter.export_starter_repo(dest)`. Keep this document and the grader separate.

| Schedule | Requests | Device blocks | Traffic |
| --- | ---: | ---: | --- |
| `visible_dev` | 5 | 256 | A light batch includes two requests with the same system prompt. |
| `withheld_mixed_burst` | 41 | 512 | Eight long requests share a 512-token prefix. Nine short prompts arrive 4 to 28 ms later. A second wave shares a shorter prefix. |
| `withheld_cancel_storm` | 33 | 512 | Clients cancel in the queue, during prefill and during decode. Further traffic forces eviction while other clients still use the same prefix. |

A full prompt block can share storage only when its tokens and its entire preceding context match. A partial block stays private. The pool tracks references to each physical block separately from the logical block tables. It returns the storage when the last owner releases it.

The grader shuffles all implementation and schedule pairs before calling the learner's spec. It collects every verdict before grading each implementation. Identical telemetry must receive identical verdicts. A spec passes only if it rejects every defective implementation on at least one schedule and accepts both valid schedulers on every schedule.

### What each check catches

| Omitted check | Defects that now pass |
| --- | --- |
| `TTFT` | M1 processes whole prefills in one launch but can admit requests out of order. M9 stops scanning the queue when the next long prompt cannot fit. |
| `OOM` | M2 admits prompt blocks only. It retries failed decode allocations until peers release memory. |
| `LeakCheck` | M3 retains a reconnect handle when a client cancels during decode. M4 does not release the staged block table when a client cancels during prefill. |
| `Throughput` | M7 splits ready streams into small decode batches. |
| `OutputIntegrity` | M6 frees shared storage while sibling streams still read it. Its final block count looks correct. |
| `Progress` | M10 stops decoding while it waits 22 ms for more transport credits. It meets the throughput target but exceeds the token gap limit. |

M0 passes `visible_dev`. Its three scheduling defects fail `TTFT`, `OOM` and `LeakCheck`. It processes whole batches, runs out of blocks and releases only the live stream ID when a client cancels before the scheduler promotes the staged block table. Both loaded runs also fail `Throughput` and `OutputIntegrity`: the server delivers too few tokens per second and loses responses after allocation failures. Only the cancel storm fails `LeakCheck`.

M5 serves one request at a time. M8 reserves the full `max_tokens` allowance at admission. On the mixed burst M8 reserves 3,008 decode blocks across the run, but the outputs use only 368. M5 and M8 miss both the latency and throughput targets.

### Valid schedulers

Both schedulers budget 128 prefill tokens per step and reserve 32 tokens of decode headroom. Short prompts receive a 40 ms admission priority advantage. A later request can pass an older request that does not fit. Once a request reaches 250 ms since its original arrival, the scheduler removes its 40 ms priority penalty and stops admitting requests behind it until it fits. Preemption does not reset its age.

V1 discards the evicted stream's device state. It reuses any resident prefix, then rebuilds the missing context from the prompt and prior output. It never sends replayed tokens to the client.

V2 copies the evicted stream's blocks into a bounded host buffer. It restores missing blocks instead of replaying the tokens. Each transfer costs 20 microseconds of setup plus the time to move 128 KiB per token at 24 GiB/s. The host buffer holds at most one device pool's worth of blocks. If an eviction cannot fit in that buffer, V2 recomputes the stream on resume. Both schedulers continue evicting peers if the first eviction releases only shared references and frees no physical block.

`engine.pr02_llm_batcher.grader.export_replay_fixture()` reruns the matrix. The JSON includes `max_tokens`, output lengths, stream events, architecture results and CRC32 checksums over little-endian 16-bit tokens. The grader compares complete token lists against a reference that uses no cache. Learner checks receive the telemetry record alone.
