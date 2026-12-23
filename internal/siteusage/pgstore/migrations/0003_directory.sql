-- Directory identity/staging only. No producer, permission, source or job is seeded.
-- A producer term has explicit provenance; it is not the writer's fence term.
CREATE TABLE site_usage.directory_producers (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    term bigint NOT NULL CHECK (term>0),
    binding_id text COLLATE "C" NOT NULL,
    state text NOT NULL CHECK (state IN ('active','frozen')),
    approval_ref text NOT NULL CHECK (octet_length(approval_ref) BETWEEN 1 AND 256),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (site_id,source_epoch,term),
    FOREIGN KEY (site_id,source_epoch,binding_id) REFERENCES site_usage.bindings ON DELETE RESTRICT
);
CREATE UNIQUE INDEX one_active_directory_producer
 ON site_usage.directory_producers(site_id,source_epoch) WHERE state='active';

-- Before a complete manifest arrives its four fields are NULL, never a fake
-- zero/digest. This permits chunk-first and manifest-first delivery alike.
CREATE TABLE site_usage.directory_runs (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    term bigint NOT NULL,
    seq bigint NOT NULL CHECK (seq>0),
    binding_id text COLLATE "C" NOT NULL,
    manifest_seen boolean NOT NULL DEFAULT false,
    observed_at bigint,
    digest bytea,
    row_count bigint,
    chunks bigint,
    status text NOT NULL DEFAULT 'staging' CHECK (status IN ('staging','accepted','rejected')),
    owner_term bigint NOT NULL CHECK (owner_term>0),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    PRIMARY KEY (site_id,source_epoch,term,seq),
    FOREIGN KEY (site_id,source_epoch,term) REFERENCES site_usage.directory_producers ON DELETE RESTRICT,
    FOREIGN KEY (site_id,source_epoch,binding_id) REFERENCES site_usage.bindings ON DELETE RESTRICT,
    CHECK ((NOT manifest_seen AND observed_at IS NULL AND digest IS NULL AND row_count IS NULL AND chunks IS NULL)
        OR (manifest_seen AND observed_at IS NOT NULL AND observed_at>0 AND digest IS NOT NULL AND octet_length(digest)=32
            AND row_count IS NOT NULL AND row_count BETWEEN 0 AND 5000 AND chunks IS NOT NULL AND chunks BETWEEN 0 AND 32
            AND ((row_count=0 AND chunks=0) OR (row_count>0 AND chunks BETWEEN 1 AND row_count)))),
    CHECK ((status='staging' AND finished_at IS NULL)
        OR (status IN ('accepted','rejected') AND finished_at IS NOT NULL AND isfinite(finished_at) AND finished_at>=started_at)),
    CHECK (status<>'accepted' OR manifest_seen)
);

CREATE TABLE site_usage.directory_chunks (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    term bigint NOT NULL,
    seq bigint NOT NULL,
    chunk_no bigint NOT NULL CHECK (chunk_no BETWEEN 0 AND 31),
    digest bytea NOT NULL CHECK (octet_length(digest)=32),
    row_count bigint NOT NULL CHECK (row_count BETWEEN 1 AND 5000),
    payload bytea NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 131072),
    PRIMARY KEY (site_id,source_epoch,term,seq,chunk_no),
    FOREIGN KEY (site_id,source_epoch,term,seq) REFERENCES site_usage.directory_runs ON DELETE RESTRICT
);

CREATE TABLE site_usage.profile_versions (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    user_id bigint NOT NULL CHECK (user_id>0),
    term bigint NOT NULL,
    seq bigint NOT NULL,
    username text COLLATE "C",
    state text NOT NULL CHECK (state IN ('known','missing','deleted')),
    PRIMARY KEY (site_id,source_epoch,user_id,term,seq),
    FOREIGN KEY (site_id,source_epoch,user_id) REFERENCES site_usage.accounts ON DELETE RESTRICT,
    FOREIGN KEY (site_id,source_epoch,term,seq) REFERENCES site_usage.directory_runs ON DELETE RESTRICT,
    CHECK ((state='known' AND username IS NOT NULL AND octet_length(username) BETWEEN 1 AND 512)
        OR (state IN ('missing','deleted') AND username IS NULL))
);

CREATE TABLE site_usage.directory_head (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    term bigint NOT NULL,
    seq bigint NOT NULL,
    PRIMARY KEY (site_id,source_epoch),
    FOREIGN KEY (site_id,source_epoch,term,seq) REFERENCES site_usage.directory_runs ON DELETE RESTRICT
);

CREATE FUNCTION site_usage.guard_directory_producer() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'directory producer history is permanent' USING ERRCODE='23514';
    END IF;
    IF TG_OP='UPDATE' THEN
        IF ROW(NEW.site_id,NEW.source_epoch,NEW.term,NEW.binding_id,NEW.approval_ref,NEW.registered_at)
           IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.term,OLD.binding_id,OLD.approval_ref,OLD.registered_at)
           OR (OLD.state='frozen' AND NEW.state<>'frozen') THEN
            RAISE EXCEPTION 'directory producer is immutable' USING ERRCODE='23514';
        END IF;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM site_usage.bindings
        WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND binding_id=NEW.binding_id AND kind='directory') THEN
        RAISE EXCEPTION 'directory binding required' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_directory_producer BEFORE INSERT OR UPDATE OR DELETE ON site_usage.directory_producers
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_producer();

CREATE FUNCTION site_usage.guard_directory_run() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE n bigint; first_no bigint; last_no bigint; rows_n numeric;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'directory receipt is permanent' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' AND NEW.status<>'staging' THEN
        RAISE EXCEPTION 'directory starts in staging' USING ERRCODE='23514';
    END IF;
    IF TG_OP='UPDATE' THEN
        IF OLD.status<>'staging' AND NEW IS DISTINCT FROM OLD THEN
            RAISE EXCEPTION 'terminal directory receipt is immutable' USING ERRCODE='23514';
        END IF;
        IF ROW(NEW.site_id,NEW.source_epoch,NEW.term,NEW.seq,NEW.binding_id,NEW.started_at)
           IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.term,OLD.seq,OLD.binding_id,OLD.started_at)
           OR NEW.owner_term<OLD.owner_term
           OR (OLD.manifest_seen AND ROW(NEW.manifest_seen,NEW.observed_at,NEW.digest,NEW.row_count,NEW.chunks)
               IS DISTINCT FROM ROW(OLD.manifest_seen,OLD.observed_at,OLD.digest,OLD.row_count,OLD.chunks)) THEN
            RAISE EXCEPTION 'directory identity or manifest is immutable' USING ERRCODE='23514';
        END IF;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM site_usage.directory_producers
        WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND binding_id=NEW.binding_id) THEN
        RAISE EXCEPTION 'directory producer binding mismatch' USING ERRCODE='23514';
    END IF;
    IF NEW.status='accepted' AND (TG_OP='INSERT' OR OLD.status='staging') THEN
        IF NOT EXISTS (SELECT 1 FROM site_usage.directory_producers p JOIN site_usage.bindings b
            ON (b.site_id,b.source_epoch,b.binding_id)=(p.site_id,p.source_epoch,p.binding_id)
            WHERE p.site_id=NEW.site_id AND p.source_epoch=NEW.source_epoch AND p.term=NEW.term
                AND p.state='active' AND b.state='active') THEN
            RAISE EXCEPTION 'directory producer not active' USING ERRCODE='23514';
        END IF;
        SELECT count(*),min(chunk_no),max(chunk_no),coalesce(sum(row_count::numeric),0)
            INTO n,first_no,last_no,rows_n FROM site_usage.directory_chunks
            WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq;
        IF NOT NEW.manifest_seen OR n<>NEW.chunks OR rows_n<>NEW.row_count
           OR (n>0 AND (first_no<>0 OR last_no<>n-1)) THEN
            RAISE EXCEPTION 'directory transport is incomplete' USING ERRCODE='23514';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_directory_run BEFORE INSERT OR UPDATE OR DELETE ON site_usage.directory_runs
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_run();

CREATE FUNCTION site_usage.guard_directory_staging_insert() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE run_state text;
BEGIN
    SELECT status INTO run_state FROM site_usage.directory_runs
        WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq FOR UPDATE;
    IF run_state IS DISTINCT FROM 'staging' THEN
        RAISE EXCEPTION 'directory payload requires staging version' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_directory_chunk_insert BEFORE INSERT ON site_usage.directory_chunks
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_staging_insert();
CREATE TRIGGER guard_profile_insert BEFORE INSERT ON site_usage.profile_versions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_staging_insert();

-- A profile may be inserted while staging, but must become accepted within the
-- same transaction. It cannot leak as a separately committed partial profile.
CREATE FUNCTION site_usage.guard_profile_commit() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM site_usage.directory_runs
        WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq AND status='accepted') THEN
        RAISE EXCEPTION 'profile commit requires accepted directory' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER guard_profile_commit AFTER INSERT ON site_usage.profile_versions
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION site_usage.guard_profile_commit();

CREATE FUNCTION site_usage.guard_directory_head() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE run_state text;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'directory head is permanent' USING ERRCODE='23514';
    END IF;
    IF TG_OP='UPDATE' AND (ROW(NEW.site_id,NEW.source_epoch) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch)
        OR ROW(NEW.term,NEW.seq)<ROW(OLD.term,OLD.seq)) THEN
        RAISE EXCEPTION 'directory head cannot change scope or move backwards' USING ERRCODE='23514';
    END IF;
    SELECT status INTO run_state FROM site_usage.directory_runs
        WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq FOR SHARE;
    IF run_state IS DISTINCT FROM 'accepted' THEN
        RAISE EXCEPTION 'directory head requires accepted version' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_directory_head BEFORE INSERT OR UPDATE OR DELETE ON site_usage.directory_head
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_head();

-- Until the separately reviewed retention protocol exists, no deletion or
-- mutation of chunks/profiles is exposed. This is not the eventual GC workflow.
CREATE TRIGGER guard_directory_chunk_history BEFORE UPDATE OR DELETE ON site_usage.directory_chunks
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER guard_profile_history BEFORE UPDATE OR DELETE ON site_usage.profile_versions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();

REVOKE ALL ON ALL TABLES IN SCHEMA site_usage FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA site_usage FROM PUBLIC;
