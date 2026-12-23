-- Expand-only identity foundation. No source origins or permissions are seeded.
CREATE TABLE site_usage.sites (
    site_id text COLLATE "C" PRIMARY KEY CHECK (site_id IN ('main','aliyun-hk')),
    label text NOT NULL CHECK (octet_length(label) BETWEEN 1 AND 256),
    domain text NOT NULL CHECK (octet_length(domain) BETWEEN 1 AND 256),
    enabled boolean NOT NULL DEFAULT false
);

CREATE TABLE site_usage.origins (
    site_id text COLLATE "C" NOT NULL REFERENCES site_usage.sites(site_id) ON DELETE RESTRICT,
    source_epoch bigint NOT NULL CHECK (source_epoch > 0),
    source_ref text COLLATE "C" NOT NULL CHECK (octet_length(source_ref) BETWEEN 1 AND 512),
    state text NOT NULL CHECK (state IN ('preparing','active','frozen','quarantined')),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    approval_ref text NOT NULL CHECK (octet_length(approval_ref) BETWEEN 1 AND 256),
    PRIMARY KEY (site_id, source_epoch)
);
CREATE UNIQUE INDEX one_active_origin ON site_usage.origins(site_id) WHERE state='active';

CREATE TABLE site_usage.bindings (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    binding_id text COLLATE "C" NOT NULL CHECK (octet_length(binding_id) BETWEEN 1 AND 128),
    kind text NOT NULL CHECK (kind IN ('usage','directory','proof')),
    producer_ref text NOT NULL CHECK (octet_length(producer_ref) BETWEEN 1 AND 512),
    config_digest bytea NOT NULL CHECK (octet_length(config_digest)=32),
    project text COLLATE "C" NOT NULL CHECK (octet_length(project) BETWEEN 1 AND 256),
    logstore text COLLATE "C" NOT NULL CHECK (octet_length(logstore) BETWEEN 1 AND 256),
    bucket text COLLATE "C" NOT NULL CHECK (octet_length(bucket) BETWEEN 1 AND 256),
    prefix text COLLATE "C" NOT NULL CHECK (octet_length(prefix) BETWEEN 1 AND 1024),
    schema_ver bigint NOT NULL CHECK (schema_ver > 0),
    state text NOT NULL CHECK (state IN ('preparing','active','frozen','quarantined')),
    PRIMARY KEY (site_id, source_epoch, binding_id),
    FOREIGN KEY (site_id, source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT,
    UNIQUE (project,logstore),
    UNIQUE (bucket,prefix)
);

CREATE TABLE site_usage.binding_shards (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    binding_id text COLLATE "C" NOT NULL,
    shard_id bigint NOT NULL CHECK (shard_id >= 0),
    PRIMARY KEY (site_id,source_epoch,binding_id,shard_id),
    FOREIGN KEY (site_id,source_epoch,binding_id) REFERENCES site_usage.bindings ON DELETE RESTRICT
);

CREATE TABLE site_usage.accounts (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    user_id bigint NOT NULL CHECK (user_id >= 0),
    identity_kind text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (site_id,source_epoch,user_id),
    FOREIGN KEY (site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT,
    CHECK ((user_id=0 AND identity_kind='unknown') OR (user_id>0 AND identity_kind='source'))
);

-- Even a currently empty source namespace cannot be reassigned to a new epoch.
CREATE FUNCTION site_usage.guard_origin_identity() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'origin identity is permanent' USING ERRCODE='23514';
    END IF;
    IF ROW(NEW.site_id,NEW.source_epoch,NEW.source_ref) IS DISTINCT FROM
       ROW(OLD.site_id,OLD.source_epoch,OLD.source_ref) THEN
        RAISE EXCEPTION 'origin identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_origin_identity BEFORE UPDATE OR DELETE ON site_usage.origins
FOR EACH ROW EXECUTE FUNCTION site_usage.guard_origin_identity();

CREATE FUNCTION site_usage.guard_binding_identity() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'binding history is permanent' USING ERRCODE='23514';
    END IF;
    IF ROW(NEW.site_id,NEW.source_epoch,NEW.binding_id,NEW.kind,NEW.producer_ref,
           NEW.config_digest,NEW.project,NEW.logstore,NEW.bucket,NEW.prefix,NEW.schema_ver)
       IS DISTINCT FROM
       ROW(OLD.site_id,OLD.source_epoch,OLD.binding_id,OLD.kind,OLD.producer_ref,
           OLD.config_digest,OLD.project,OLD.logstore,OLD.bucket,OLD.prefix,OLD.schema_ver) THEN
        RAISE EXCEPTION 'binding identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_binding_identity BEFORE UPDATE OR DELETE ON site_usage.bindings
FOR EACH ROW EXECUTE FUNCTION site_usage.guard_binding_identity();

CREATE FUNCTION site_usage.guard_permanent_row() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'identity history is permanent' USING ERRCODE='23514';
    END IF;
    IF NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION 'identity history is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_account_identity BEFORE UPDATE OR DELETE ON site_usage.accounts
FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER guard_shard_identity BEFORE UPDATE OR DELETE ON site_usage.binding_shards
FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();

REVOKE ALL ON ALL TABLES IN SCHEMA site_usage FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA site_usage FROM PUBLIC;
