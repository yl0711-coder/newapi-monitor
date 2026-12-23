-- Keep the actual GET tag separate from discovery metadata. NULL means not
-- known, including legacy imports; never backfill it from a listing tag.
ALTER TABLE site_usage.ingest_jobs ADD COLUMN verified_etag text
 CHECK(verified_etag IS NULL OR octet_length(verified_etag)<=1024);
