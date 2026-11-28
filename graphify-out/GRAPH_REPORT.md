# Graph Report - projecta-jobs-sync  (2026-11-28)

## Corpus Check
- 14 files · ~12,829 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 1 file(s) not represented in the graph (top: (none) 1)

## Summary
- 379 nodes · 816 edges · 13 communities
- Extraction: 97% EXTRACTED · 3% INFERRED · 0% AMBIGUOUS · INFERRED: 25 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `596a112c`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- telegram_scraper.py
- Update
- telegram_sync.py
- telegram_pipeline.py
- FakeQuery
- Query
- env
- map_batch_items
- find_duplicates
- is_job_candidate
- _parse_schema
- .normalize
- closure_normalize

## God Nodes (most connected - your core abstractions)
1. `process_receipt()` - 21 edges
2. `drain_inbox()` - 20 edges
3. `ingest_message()` - 19 edges
4. `ParsedPost` - 17 edges
5. `job_records()` - 17 edges
6. `raw_record()` - 16 edges
7. `fallback_post()` - 14 edges
8. `locations()` - 13 edges
9. `classify_roles()` - 13 edges
10. `FakeQuery` - 13 edges

## Surprising Connections (you probably didn't know these)
- `row()` --calls--> `text_hash()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_scraper.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py

## Import Cycles
- None detected.

## Communities (13 total, 0 thin omitted)

### Community 0 - "telegram_scraper.py"
Cohesion: 0.07
Nodes (36): classify_roles(), employment_type(), locations(), normalize(), build_record(), check_database_schema(), coarse_dedup_hash(), enrich_contacts() (+28 more)

### Community 1 - "Update"
Cohesion: 0.10
Nodes (8): hold_receipt(), record_failed_receipt(), retry_due(), retry_state(), due_row(), RetryCapTest, Update, UpdateDB

### Community 2 - "telegram_sync.py"
Cohesion: 0.12
Nodes (22): enqueue_post(), channels_from_env(), required(), baghdad_hour(), checkpoint_cursor(), cursor_value(), listen(), catchup() (+14 more)

### Community 3 - "telegram_pipeline.py"
Cohesion: 0.07
Nodes (29): batch_due(), commit_jobs(), deletion_decision(), drain_inbox(), process(), fallback_post(), ingest_native_message(), job_records() (+21 more)

### Community 4 - "FakeQuery"
Cohesion: 0.06
Nodes (16): fetch_public_posts(), DuplicateTest, commit(), run(), run(), FairnessTest, process(), run() (+8 more)

### Community 5 - "Query"
Cohesion: 0.07
Nodes (6): DB, Query, run(), table(), BatchTriggerTest, queued_row()

### Community 6 - "env"
Cohesion: 0.06
Nodes (32): concurrency, cancel-in-progress, group, GEMINI_API_KEY, SUPABASE_SERVICE_ROLE_KEY, SUPABASE_URL, TELEGRAM_API_HASH, TELEGRAM_API_ID (+24 more)

### Community 7 - "map_batch_items"
Cohesion: 0.12
Nodes (11): map_batch_items(), _parse_after_timeout(), _parse_batch_call(), parse_jobs_batch(), validation_detail(), TimeoutFallbackTest, flaky(), parse() (+3 more)

### Community 8 - "find_duplicates"
Cohesion: 0.38
Nodes (5): find_duplicates(), index(), signatures(), content_signature(), dedup_hash()

### Community 9 - "is_job_candidate"
Cohesion: 0.26
Nodes (3): is_job_candidate(), normalize(), PrefilterTest

### Community 10 - "_parse_schema"
Cohesion: 0.17
Nodes (5): discover_models(), model_candidates(), _parse_schema(), ModelCandidateTest, __aiter__()

### Community 11 - ".normalize"
Cohesion: 0.20
Nodes (5): BatchEnvelope, normalize_bool(), normalize_choice(), normalize_employment(), normalize_role()

### Community 12 - "closure_normalize"
Cohesion: 0.36
Nodes (6): all_positions_signal(), closure_negated(), closure_normalize(), closure_signal(), _contains_any(), explicit_closure()

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `drain_inbox()` connect `telegram_pipeline.py` to `Update`, `telegram_sync.py`, `FakeQuery`, `Query`, `map_batch_items`, `find_duplicates`?**
  _High betweenness centrality (0.076) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `ingest_message()` (e.g. with `enrich_contacts()` and `existing_hash()`) actually correct?**
  _`ingest_message()` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `telegram_scraper.py` be split into smaller, more focused modules?**
  _Cohesion score 0.07204968944099378 - nodes in this community are weakly interconnected._
- **Why does `Query` connect `Query` to `FakeQuery`?**
  _High betweenness centrality (0.055) - this node is a cross-community bridge._
- **Should `Update` be split into smaller, more focused modules?**
  _Cohesion score 0.09666666666666666 - nodes in this community are weakly interconnected._
- **Should `telegram_sync.py` be split into smaller, more focused modules?**
  _Cohesion score 0.125 - nodes in this community are weakly interconnected._
- **Should `telegram_pipeline.py` be split into smaller, more focused modules?**
  _Cohesion score 0.0734006734006734 - nodes in this community are weakly interconnected._