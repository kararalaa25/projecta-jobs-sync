# Graph Report - projecta-jobs-sync  (2026-11-29)

## Corpus Check
- 16 files · ~16,100 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 1 file(s) not represented in the graph (top: (none) 1)

## Summary
- 470 nodes · 980 edges · 13 communities (12 shown, 1 thin omitted)
- Extraction: 97% EXTRACTED · 3% INFERRED · 0% AMBIGUOUS · INFERRED: 34 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `08e6f71a`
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

## God Nodes (most connected - your core abstractions)
1. `process_receipt()` - 25 edges
2. `drain_inbox()` - 21 edges
3. `ParsedPost` - 21 edges
4. `job_records()` - 19 edges
5. `ingest_message()` - 19 edges
6. `HealingQuery` - 17 edges
7. `raw_record()` - 16 edges
8. `env` - 13 edges
9. `_validate_parsed_post()` - 13 edges
10. `run()` - 13 edges

## Surprising Connections (you probably didn't know these)
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_two_stage.py → telegram_pipeline.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_two_stage.py → telegram_pipeline.py
- `row()` --calls--> `text_hash()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_scraper.py
- `run()` --indirect_call--> `rows()`  [INFERRED]
  tests/test_two_stage.py → tests/test_validation_resilience.py
- `run()` --calls--> `drain_inbox()`  [EXTRACTED]
  tests/test_publish_reliability.py → telegram_pipeline.py

## Import Cycles
- None detected.

## Communities (13 total, 1 thin omitted)

### Community 0 - "telegram_scraper.py"
Cohesion: 0.06
Nodes (44): classify_roles(), employment_type(), locations(), normalize(), enqueue_post(), _fallback_item(), ingest_native_message(), job_records() (+36 more)

### Community 1 - "test_sync_healing.py"
Cohesion: 0.06
Nodes (15): ingestion_allowed(), is_agency_or_distributor(), AgencyDistributorFilterTest, commit(), GeminiFallbackTest, HealingDB, HealingQuery, NonJobFilteredTest (+7 more)

### Community 2 - "telegram_sync.py"
Cohesion: 0.11
Nodes (24): cleanup_stuck_retries(), reconcile_missing_jobs(), retry_io(), channels_from_env(), required(), baghdad_hour(), checkpoint_cursor(), cursor_value() (+16 more)

### Community 3 - "telegram_pipeline.py"
Cohesion: 0.07
Nodes (20): commit_jobs(), process(), fallback_post(), find_duplicates(), index(), signatures(), pending_rpc_unavailable(), process_receipt() (+12 more)

### Community 4 - "FakeQuery"
Cohesion: 0.07
Nodes (18): drain_inbox(), review_held(), DuplicateTest, commit(), run(), run(), FairnessTest, process() (+10 more)

### Community 5 - "Query"
Cohesion: 0.05
Nodes (10): hold_receipt(), CrossChannelBatchingTest, DB, due_row(), Query, RetryCapTest, Update, UpdateDB (+2 more)

### Community 6 - "env"
Cohesion: 0.06
Nodes (34): concurrency, cancel-in-progress, group, GEMINI_API_KEY, GROQ_API_KEY, GROQ_MODEL, SUPABASE_SERVICE_ROLE_KEY, SUPABASE_URL (+26 more)

### Community 7 - "test_validation_resilience.py"
Cohesion: 0.07
Nodes (15): discover_models(), map_batch_items(), model_candidates(), _parse_after_timeout(), _parse_batch_call(), parse_jobs_batch(), _parse_schema(), validation_detail() (+7 more)

### Community 8 - "_Query"
Cohesion: 0.08
Nodes (9): batch_due(), fetch_public_posts(), BatchTriggerTest, LimitRegressionTest, _DB, _Query, fake_process(), run() (+1 more)

### Community 9 - "is_job_candidate"
Cohesion: 0.26
Nodes (3): is_job_candidate(), normalize(), PrefilterTest

### Community 11 - "ParsedPost"
Cohesion: 0.12
Nodes (11): BatchEnvelope, BatchPost, ExtractedJob, normalize_choice(), parse_jobs(), parse_jobs_with_groq(), ParsedPost, resolve_classification() (+3 more)

### Community 12 - "deletion_decision"
Cohesion: 0.20
Nodes (10): deletion_decision(), published_source_hashes(), all_positions_signal(), closure_negated(), closure_normalize(), closure_signal(), _contains_any(), explicit_closure() (+2 more)

## Knowledge Gaps
- **1 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `drain_inbox()` connect `FakeQuery` to `test_sync_healing.py`, `telegram_sync.py`, `telegram_pipeline.py`, `Query`, `test_validation_resilience.py`, `_Query`?**
  _High betweenness centrality (0.082) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `ingest_message()` (e.g. with `enrich_contacts()` and `existing_hash()`) actually correct?**
  _`ingest_message()` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `telegram_scraper.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06450617283950617 - nodes in this community are weakly interconnected._
- **Should `test_sync_healing.py` be split into smaller, more focused modules?**
  _Cohesion score 0.06363636363636363 - nodes in this community are weakly interconnected._
- **Should `telegram_sync.py` be split into smaller, more focused modules?**
  _Cohesion score 0.10668563300142248 - nodes in this community are weakly interconnected._
- **Should `telegram_pipeline.py` be split into smaller, more focused modules?**
  _Cohesion score 0.0664451827242525 - nodes in this community are weakly interconnected._
- **Should `FakeQuery` be split into smaller, more focused modules?**
  _Cohesion score 0.06859903381642513 - nodes in this community are weakly interconnected._