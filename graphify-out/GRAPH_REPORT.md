# Graph Report - projecta-jobs-sync  (2026-11-29)

## Corpus Check
- 16 files · ~16,669 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 1 file(s) not represented in the graph (top: (none) 1)

## Summary
- 494 nodes · 1016 edges · 16 communities (14 shown, 2 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 37 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `8a385121`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- telegram_scraper.py
- test_sync_healing.py
- telegram_sync.py
- telegram_pipeline.py
- FakeQuery
- Query
- env
- test_validation_resilience.py
- _Query
- is_job_candidate
- ParsedPost
- deletion_decision
- _Query
- FakeQuery
- find_duplicates

## God Nodes (most connected - your core abstractions)
1. `process_receipt()` - 25 edges
2. `drain_inbox()` - 22 edges
3. `ParsedPost` - 21 edges
4. `job_records()` - 19 edges
5. `ingest_message()` - 19 edges
6. `HealingQuery` - 17 edges
7. `raw_record()` - 16 edges
8. `scheduled_sync()` - 13 edges
9. `Query` - 13 edges
10. `FakeQuery` - 13 edges

## Surprising Connections (you probably didn't know these)
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_two_stage.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_two_stage.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_two_stage.py → telegram_pipeline.py
- `row()` --calls--> `text_hash()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_scraper.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py

## Import Cycles
- None detected.

## Communities (16 total, 2 thin omitted)

### Community 0 - "telegram_scraper.py"
Cohesion: 0.06
Nodes (45): classify_roles(), employment_type(), locations(), normalize(), enqueue_post(), _fallback_item(), ingest_native_message(), job_records() (+37 more)

### Community 1 - "test_sync_healing.py"
Cohesion: 0.07
Nodes (11): commit(), GeminiFallbackTest, HealingDB, HealingQuery, NonJobFilteredTest, now_iso(), ReconciliationTest, select_stub() (+3 more)

### Community 2 - "telegram_sync.py"
Cohesion: 0.10
Nodes (24): cleanup_stuck_retries(), reconcile_missing_jobs(), retry_io(), channels_from_env(), required(), baghdad_hour(), checkpoint_cursor(), cursor_value() (+16 more)

### Community 3 - "telegram_pipeline.py"
Cohesion: 0.09
Nodes (8): hold_receipt(), retry_due(), retry_state(), CleanupStuckRetriesTest, due_row(), RetryCapTest, Update, UpdateDB

### Community 4 - "FakeQuery"
Cohesion: 0.10
Nodes (17): drain_inbox(), review_held(), DuplicateTest, commit(), run(), run(), FairnessTest, process() (+9 more)

### Community 5 - "Query"
Cohesion: 0.07
Nodes (5): CrossChannelBatchingTest, DB, Query, run(), table()

### Community 6 - "env"
Cohesion: 0.06
Nodes (34): concurrency, cancel-in-progress, group, GEMINI_API_KEY, GROQ_API_KEY, GROQ_MODEL, SUPABASE_SERVICE_ROLE_KEY, SUPABASE_URL (+26 more)

### Community 7 - "test_validation_resilience.py"
Cohesion: 0.14
Nodes (9): map_batch_items(), _parse_after_timeout(), _parse_batch_call(), parse_jobs_batch(), _parse_schema(), validation_detail(), BatchMappingTest, item() (+1 more)

### Community 8 - "_Query"
Cohesion: 0.09
Nodes (6): batch_due(), BatchTriggerTest, LimitRegressionTest, _DB, _Query, queued_row()

### Community 9 - "is_job_candidate"
Cohesion: 0.26
Nodes (3): is_job_candidate(), normalize(), PrefilterTest

### Community 11 - "ParsedPost"
Cohesion: 0.06
Nodes (24): commit_jobs(), process(), fallback_post(), pending_rpc_unavailable(), process_receipt(), held(), use_fallback(), record_failed_receipt() (+16 more)

### Community 12 - "deletion_decision"
Cohesion: 0.12
Nodes (14): deletion_decision(), published_source_hashes(), all_positions_signal(), closure_negated(), closure_normalize(), closure_signal(), _contains_any(), explicit_closure() (+6 more)

### Community 13 - "_Query"
Cohesion: 0.07
Nodes (11): discover_models(), model_candidates(), BacklogDrainTest, _DB, _Query, run(), fake_process(), run() (+3 more)

### Community 15 - "find_duplicates"
Cohesion: 0.32
Nodes (6): find_duplicates(), index(), signatures(), _queued_at(), content_signature(), dedup_hash()

## Knowledge Gaps
- **2 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `drain_inbox()` connect `FakeQuery` to `telegram_sync.py`, `telegram_pipeline.py`, `Query`, `test_validation_resilience.py`, `_Query`, `ParsedPost`, `deletion_decision`, `_Query`, `find_duplicates`?**
  _High betweenness centrality (0.083) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `ingest_message()` (e.g. with `enrich_contacts()` and `existing_hash()`) actually correct?**
  _`ingest_message()` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `telegram_scraper.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06296296296296296 - nodes in this community are weakly interconnected._
- **Why does `LimitRegressionTest` connect `_Query` to `telegram_pipeline.py`?**
  _High betweenness centrality (0.071) - this node is a cross-community bridge._
- **Should `test_sync_healing.py` be split into smaller, more focused modules?**
  _Cohesion score 0.07058823529411765 - nodes in this community are weakly interconnected._
- **Why does `HealingQuery` connect `test_sync_healing.py` to `telegram_pipeline.py`?**
  _High betweenness centrality (0.055) - this node is a cross-community bridge._
- **Should `telegram_sync.py` be split into smaller, more focused modules?**
  _Cohesion score 0.09957325746799431 - nodes in this community are weakly interconnected._