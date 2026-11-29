-- ============================================================================
-- Telegram ingestion cleanup: agency / distributor / reseller rows
-- ============================================================================
-- Safe to run in Supabase SQL Editor as service_role.
--
-- Strategy:
--   1. SELECT preview (read-only): list candidate bad rows and the three
--      specific UUIDs so you can verify before deleting anything.
--   2. DELETE: remove agency/distributor/reseller rows that are commercial
--      channel-partner recruitment, not employment job offers.
--
-- Run step 1 first. Only run the DELETE in step 2 after you have confirmed the
-- preview returns exactly the rows you want to remove.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Step 1a: PREVIEW — agency / distributor / reseller candidate rows (read-only)
-- ----------------------------------------------------------------------------
-- Matches commercial channel-partner recruitment terms in title or raw text.
-- Intentionally excludes "مندوب طبي" / "مندوب علمي" (medical rep, a real job).
SELECT
    id,
    title,
    city,
    role_category,
    source_posted_at,
    source_text_hash,
    raw_text
FROM public.job_offers
WHERE source = 'telegram'
  AND (
        title ILIKE '%وكلاء%' OR raw_text ILIKE '%وكلاء%' OR
        title ILIKE '%وكالة%' OR raw_text ILIKE '%وكالة%' OR
        title ILIKE '%موزع%'  OR raw_text ILIKE '%موزع%'  OR
        title ILIKE '%فرنشايز%' OR raw_text ILIKE '%فرنشايز%' OR
        title ILIKE '%فرانشايز%' OR raw_text ILIKE '%فرانشايز%'
      )
  AND NOT (
        raw_text ILIKE '%مندوب طبي%' OR raw_text ILIKE '%مندوب علمي%' OR
        title   ILIKE '%مندوب طبي%' OR title   ILIKE '%مندوب علمي%'
      )
ORDER BY source_posted_at DESC NULLS LAST, id;

-- ----------------------------------------------------------------------------
-- Step 1b: PREVIEW — the three specific UUIDs: distinct or duplicates? (read-only)
-- ----------------------------------------------------------------------------
-- Compare source_text_hash: identical hash = same source post (duplicate).
SELECT
    id,
    title,
    city,
    role_category,
    source_posted_at,
    source_text_hash
FROM public.job_offers
WHERE id IN (
    '1c103e7a-f3c3-5fa5-b338-267253ecd785',
    '76e8a5cb-2819-5b18-93b9-0eb61b2bde08',
    '4f5c1fc1-b267-50e3-a509-7f86b27ee76f'
)
ORDER BY source_posted_at DESC NULLS LAST, id;

-- ----------------------------------------------------------------------------
-- Step 1c: PREVIEW — near-duplicate offers (same title + posted_at, different id)
-- ----------------------------------------------------------------------------
-- Shows groups of Telegram offers that share title and posted_at, which are the
-- exact symptom described (duplicate-looking cards side by side).
SELECT
    title,
    source_posted_at,
    count(*) AS dup_count,
    array_agg(id ORDER BY id) AS ids,
    array_agg(DISTINCT source_text_hash) AS distinct_hashes
FROM public.job_offers
WHERE source = 'telegram'
GROUP BY title, source_posted_at
HAVING count(*) > 1
ORDER BY source_posted_at DESC NULLS LAST, dup_count DESC, title;

-- ----------------------------------------------------------------------------
-- Step 2: DELETE — agency / distributor / reseller rows (RUN ONLY AFTER VERIFY)
-- ----------------------------------------------------------------------------
-- Uncomment and execute only after step 1 previews confirm the target rows.
-- This does NOT touch rows whose raw_text/title indicates a medical rep
-- ("مندوب طبي" / "مندوب علمي"), which are legitimate employment offers.

-- DELETE FROM public.job_offers
-- WHERE source = 'telegram'
--   AND (
--         title ILIKE '%وكلاء%' OR raw_text ILIKE '%وكلاء%' OR
--         title ILIKE '%وكالة%' OR raw_text ILIKE '%وكالة%' OR
--         title ILIKE '%موزع%'  OR raw_text ILIKE '%موزع%'  OR
--         title ILIKE '%فرنشايز%' OR raw_text ILIKE '%فرنشايز%' OR
--         title ILIKE '%فرانشايز%' OR raw_text ILIKE '%فرانشايز%'
--       )
--   AND NOT (
--         raw_text ILIKE '%مندوب طبي%' OR raw_text ILIKE '%مندوب علمي%' OR
--         title   ILIKE '%مندوب طبي%' OR title   ILIKE '%مندوب علمي%'
--       );

-- ============================================================================
-- Verification after DELETE (read-only): agency rows should be gone.
-- ============================================================================
-- SELECT count(*) AS remaining_agency_rows
-- FROM public.job_offers
-- WHERE source = 'telegram'
--   AND (
--         title ILIKE '%وكلاء%' OR raw_text ILIKE '%وكلاء%' OR
--         title ILIKE '%وكالة%' OR raw_text ILIKE '%وكالة%' OR
--         title ILIKE '%موزع%'  OR raw_text ILIKE '%موزع%'  OR
--         title ILIKE '%فرنشايز%' OR raw_text ILIKE '%فرنشايز%' OR
--         title ILIKE '%فرانشايز%' OR raw_text ILIKE '%فرانشايز%'
--       );
