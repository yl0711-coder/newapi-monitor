-- Expand-only fencing foundation. No lease or live source is seeded.
CREATE TABLE site_usage.writer_fence (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    holder text COLLATE "C" NOT NULL CHECK (octet_length(holder) BETWEEN 1 AND 128),
    term bigint NOT NULL CHECK (term > 0),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    PRIMARY KEY (site_id, source_epoch),
    FOREIGN KEY (site_id, source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);

-- Keep the counter even after release. A restart must not revive an old term.
CREATE FUNCTION site_usage.guard_writer_fence() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'writer term history is permanent' USING ERRCODE='23514';
    END IF;
    IF ROW(NEW.site_id,NEW.source_epoch) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch)
       OR NEW.term < OLD.term
       OR (NEW.term=OLD.term AND NEW.holder<>OLD.holder) THEN
        RAISE EXCEPTION 'writer identity or term is invalid' USING ERRCODE='23514';
    END IF;
    IF NEW.term>OLD.term THEN
        IF OLD.expires_at>clock_timestamp() OR NEW.term<>OLD.term+1 THEN
            RAISE EXCEPTION 'writer takeover is invalid' USING ERRCODE='23514';
        END IF;
    ELSIF NEW.expires_at>OLD.expires_at AND OLD.expires_at<=clock_timestamp() THEN
        RAISE EXCEPTION 'expired writer cannot renew' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_writer_fence BEFORE UPDATE OR DELETE ON site_usage.writer_fence
FOR EACH ROW EXECUTE FUNCTION site_usage.guard_writer_fence();

REVOKE ALL ON site_usage.writer_fence FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_writer_fence() FROM PUBLIC;
