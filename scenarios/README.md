# ProofRig V1 Launch Trio (`scenarios/`)

Anthropic-aligned v1 launch trio — every scenario must empirically trap blind frontier agents (`gpt-6.3-astra` & `gemini-helium`) on a clean zero-leakage starter repo before shipping:

1. **`PR-01` · Crash-Durable Checkout & Pool Collapse** — working reference + leak-free 8-mutant / 2-valid-architecture black-box grader in `../engine/pr01_checkout/`. Empirically defeated both blind `gpt-6.3-astra` and `gemini-helium` (`2/2` orphaned paid charges on crash-restart).
2. **`PR-02` · LLM Inference Batcher & KV-Cache Scheduler** — planned: dynamic batching, TTFT p99 collapse under mixed prompt lengths, KV-cache OOM, and leaked KV blocks on stream cancellation.
3. **`PR-03` · "One Layer Lower" Distributed Checkpoint / Artifact Fan-Out** — planned: trace-driven bottleneck debugging, per-host bandwidth/memory invariants, partial-chunk integrity across node restarts, and straggler deadlocks.
