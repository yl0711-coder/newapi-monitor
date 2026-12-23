-- Metadata/holds only. No payload deletion, default policy or worker enabled.
CREATE TABLE site_usage.hour_state (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 hour_start bigint NOT NULL CHECK(hour_start>0 AND hour_start%3600=0),
 input_rev bigint NOT NULL DEFAULT 1 CHECK(input_rev>0),
 current_gen bigint CHECK(current_gen>0), running_gen bigint CHECK(running_gen>0),
 dirty_since timestamptz, blocked_reason text,
 coverage_rev bigint NOT NULL DEFAULT 1 CHECK(coverage_rev>0),
 proof_rev bigint CHECK(proof_rev>0), observed_until bigint, closed_at timestamptz,
 revoke_rev bigint NOT NULL DEFAULT 1 CHECK(revoke_rev>0),
 next_due_at timestamptz, retry_at timestamptz,
 next_generation bigint NOT NULL DEFAULT 1 CHECK(next_generation>0),
 PRIMARY KEY(site_id,source_epoch,hour_start),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);
CREATE INDEX hour_due ON site_usage.hour_state(site_id,source_epoch,next_due_at,hour_start);
CREATE TABLE site_usage.builds (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 hour_start bigint NOT NULL, generation bigint NOT NULL CHECK(generation>0),
 input_rev bigint NOT NULL CHECK(input_rev>0),
 policy_ref jsonb NOT NULL CHECK(jsonb_typeof(policy_ref)='object'),
 cutoff bigint NOT NULL CHECK(cutoff>hour_start AND cutoff<=hour_start+3600 AND cutoff%300=0),
 fact_digest bytea CHECK(fact_digest IS NULL OR octet_length(fact_digest)=32),
 checked_at timestamptz, published_at timestamptz, retired_at timestamptz, finished_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
 owner_term bigint NOT NULL CHECK(owner_term>0),
 state text NOT NULL DEFAULT 'building' CHECK(state IN ('building','ready','retired','failed','purging','purged')),
 PRIMARY KEY(site_id,source_epoch,hour_start,generation),
 FOREIGN KEY(site_id,source_epoch,hour_start) REFERENCES site_usage.hour_state ON DELETE RESTRICT,
 CHECK(checked_at IS NULL OR isfinite(checked_at) AND checked_at>=created_at),
 CHECK(published_at IS NULL OR isfinite(published_at) AND published_at>=checked_at AND checked_at IS NOT NULL AND fact_digest IS NOT NULL),
 CHECK(retired_at IS NULL OR isfinite(retired_at) AND retired_at>=published_at AND published_at IS NOT NULL),
 CHECK(finished_at IS NULL OR isfinite(finished_at) AND finished_at>=created_at),
 CHECK((state='building' AND published_at IS NULL AND retired_at IS NULL AND finished_at IS NULL)
 OR (state='ready' AND published_at IS NOT NULL AND retired_at IS NULL)
 OR (state='retired' AND published_at IS NOT NULL AND retired_at IS NOT NULL)
 OR (state='failed' AND published_at IS NULL AND finished_at IS NOT NULL)
 OR (state IN ('purging','purged') AND (retired_at IS NOT NULL OR published_at IS NULL AND finished_at IS NOT NULL)))
);
ALTER TABLE site_usage.hour_state ADD FOREIGN KEY(site_id,source_epoch,hour_start,current_gen)
 REFERENCES site_usage.builds ON DELETE RESTRICT;
ALTER TABLE site_usage.hour_state ADD FOREIGN KEY(site_id,source_epoch,hour_start,running_gen)
 REFERENCES site_usage.builds ON DELETE RESTRICT;

CREATE TABLE site_usage.build_holds (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 hour_start bigint NOT NULL, generation bigint NOT NULL,
 kind text NOT NULL CHECK(kind IN ('verify','restore','export','review')),
 ref_id text COLLATE "C" NOT NULL CHECK(ref_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 owner_ref text NOT NULL CHECK(owner_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
 review_at timestamptz NOT NULL CHECK(isfinite(review_at)),
 released_at timestamptz, release_evidence text,
 PRIMARY KEY(site_id,source_epoch,hour_start,generation,kind,ref_id),
 FOREIGN KEY(site_id,source_epoch,hour_start,generation) REFERENCES site_usage.builds ON DELETE RESTRICT,
 CHECK(review_at>=created_at),
 CHECK((released_at IS NULL AND release_evidence IS NULL) OR (released_at IS NOT NULL AND isfinite(released_at) AND released_at>=created_at AND release_evidence IS NOT NULL AND release_evidence ~ '^[A-Za-z0-9_-]{1,128}$'))
);
CREATE INDEX build_live_holds ON site_usage.build_holds(site_id,source_epoch,hour_start,generation) WHERE released_at IS NULL;

CREATE TABLE site_usage.directory_payload_state (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL, term bigint NOT NULL, seq bigint NOT NULL,
 state text NOT NULL DEFAULT 'intact' CHECK(state IN ('intact','purging','purged')),
 published_at timestamptz CHECK(published_at IS NULL OR isfinite(published_at)),
 evidence_ref text CHECK(evidence_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
 PRIMARY KEY(site_id,source_epoch,term,seq),
 FOREIGN KEY(site_id,source_epoch,term,seq) REFERENCES site_usage.directory_runs ON DELETE RESTRICT
);
CREATE TABLE site_usage.directory_holds (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL, term bigint NOT NULL, seq bigint NOT NULL,
 kind text NOT NULL CHECK(kind IN ('verify','restore','export','review')),
 ref_id text COLLATE "C" NOT NULL CHECK(ref_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 owner_ref text NOT NULL CHECK(owner_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
 review_at timestamptz NOT NULL CHECK(isfinite(review_at)),
 released_at timestamptz, release_evidence text,
 PRIMARY KEY(site_id,source_epoch,term,seq,kind,ref_id),
 FOREIGN KEY(site_id,source_epoch,term,seq) REFERENCES site_usage.directory_runs ON DELETE RESTRICT,
 CHECK(review_at>=created_at),
 CHECK((released_at IS NULL AND release_evidence IS NULL) OR (released_at IS NOT NULL AND isfinite(released_at) AND released_at>=created_at AND release_evidence IS NOT NULL AND release_evidence ~ '^[A-Za-z0-9_-]{1,128}$'))
);
CREATE INDEX directory_live_holds ON site_usage.directory_holds(site_id,source_epoch,term,seq) WHERE released_at IS NULL;

CREATE FUNCTION site_usage.guard_hold() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $hold$
 DECLARE s text;
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'hold history is permanent' USING ERRCODE='23514'; END IF;
 IF TG_OP='UPDATE' THEN
  IF (to_jsonb(NEW)-'released_at'-'release_evidence') IS DISTINCT FROM (to_jsonb(OLD)-'released_at'-'release_evidence')
   OR OLD.released_at IS NOT NULL AND NEW IS DISTINCT FROM OLD OR NEW.released_at IS NULL THEN
   RAISE EXCEPTION 'hold may only be explicitly released once' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 IF NEW.released_at IS NOT NULL THEN RAISE EXCEPTION 'hold starts active' USING ERRCODE='23514'; END IF;
 IF TG_TABLE_NAME='build_holds' THEN
  SELECT state INTO s FROM site_usage.builds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch
   AND hour_start=NEW.hour_start AND generation=NEW.generation FOR UPDATE;
 ELSE
  SELECT state INTO s FROM site_usage.directory_payload_state WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch
   AND term=NEW.term AND seq=NEW.seq FOR UPDATE;
 END IF;
 IF s IS NULL OR s IN ('purging','purged') THEN RAISE EXCEPTION 'version cannot be held' USING ERRCODE='23514'; END IF;
 RETURN NEW;
 END $hold$;
CREATE TRIGGER guard_build_hold BEFORE INSERT OR UPDATE OR DELETE ON site_usage.build_holds FOR EACH ROW EXECUTE FUNCTION site_usage.guard_hold();
CREATE TRIGGER guard_directory_hold BEFORE INSERT OR UPDATE OR DELETE ON site_usage.directory_holds FOR EACH ROW EXECUTE FUNCTION site_usage.guard_hold();

CREATE FUNCTION site_usage.guard_build() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $build$
 DECLARE next_gen bigint; current_g bigint; running_g bigint; terminal_at timestamptz;
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'build metadata is permanent' USING ERRCODE='23514'; END IF;
 IF TG_OP='INSERT' THEN
  IF NEW.state<>'building' THEN RAISE EXCEPTION 'build starts building' USING ERRCODE='23514'; END IF;
  SELECT next_generation INTO next_gen FROM site_usage.hour_state WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start FOR UPDATE;
  IF next_gen IS DISTINCT FROM NEW.generation THEN RAISE EXCEPTION 'generation not next' USING ERRCODE='23514'; END IF;
  UPDATE site_usage.hour_state SET next_generation=next_generation+1 WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start;
  RETURN NEW;
 END IF;
 IF ROW(NEW.site_id,NEW.source_epoch,NEW.hour_start,NEW.generation,NEW.input_rev,NEW.policy_ref,NEW.cutoff,NEW.created_at)
 IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.hour_start,OLD.generation,OLD.input_rev,OLD.policy_ref,OLD.cutoff,OLD.created_at)
 OR NEW.owner_term<OLD.owner_term THEN RAISE EXCEPTION 'build identity immutable' USING ERRCODE='23514'; END IF;
 IF OLD.state<>'building' AND ROW(NEW.fact_digest,NEW.checked_at,NEW.published_at,NEW.owner_term,NEW.finished_at)
 IS DISTINCT FROM ROW(OLD.fact_digest,OLD.checked_at,OLD.published_at,OLD.owner_term,OLD.finished_at) THEN
  RAISE EXCEPTION 'published or terminal metadata immutable' USING ERRCODE='23514'; END IF;
 IF OLD.retired_at IS NOT NULL AND NEW.retired_at IS DISTINCT FROM OLD.retired_at THEN RAISE EXCEPTION 'retirement immutable' USING ERRCODE='23514'; END IF;
 IF NEW.state=OLD.state THEN RETURN NEW; END IF;
 IF OLD.state='building' AND NEW.state IN ('ready','failed') THEN RETURN NEW; END IF;
 IF OLD.state='ready' AND NEW.state='retired' THEN RETURN NEW; END IF;
 IF OLD.state IN ('retired','failed') AND NEW.state='purging' THEN
  terminal_at:=coalesce(OLD.retired_at,OLD.finished_at);
  SELECT current_gen,running_gen INTO current_g,running_g FROM site_usage.hour_state WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start;
  IF terminal_at IS NULL OR terminal_at>clock_timestamp()-interval '24 hours'
   OR current_g=NEW.generation OR running_g=NEW.generation
   OR EXISTS(SELECT 1 FROM site_usage.build_holds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start AND generation=NEW.generation AND released_at IS NULL) THEN
   RAISE EXCEPTION 'build protected' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 -- Payload tables do not exist yet: completing purge is deliberately disabled.
 RAISE EXCEPTION 'unsupported build transition' USING ERRCODE='23514';
 END $build$;
CREATE TRIGGER guard_build BEFORE INSERT OR UPDATE OR DELETE ON site_usage.builds FOR EACH ROW EXECUTE FUNCTION site_usage.guard_build();

CREATE FUNCTION site_usage.guard_hour_state() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $hour$
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'hour metadata is permanent' USING ERRCODE='23514'; END IF;
 IF TG_OP='UPDATE' AND (ROW(NEW.site_id,NEW.source_epoch,NEW.hour_start) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.hour_start)
  OR NEW.input_rev<OLD.input_rev OR NEW.next_generation<OLD.next_generation OR NEW.coverage_rev<OLD.coverage_rev OR NEW.revoke_rev<OLD.revoke_rev) THEN
  RAISE EXCEPTION 'hour identity/revision cannot regress' USING ERRCODE='23514'; END IF;
 RETURN NEW;
 END $hour$;
CREATE TRIGGER guard_hour_state BEFORE UPDATE OR DELETE ON site_usage.hour_state FOR EACH ROW EXECUTE FUNCTION site_usage.guard_hour_state();
CREATE FUNCTION site_usage.check_hour_heads() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $heads$
 DECLARE current_g bigint; running_g bigint; current_state text; running_state text;
 BEGIN
 SELECT current_gen,running_gen INTO current_g,running_g FROM site_usage.hour_state WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start;
 IF current_g IS NOT NULL THEN
  SELECT state INTO current_state FROM site_usage.builds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start AND generation=current_g;
  IF current_state IS DISTINCT FROM 'ready' THEN RAISE EXCEPTION 'current generation not ready' USING ERRCODE='23514'; END IF;
 END IF;
 IF running_g IS NOT NULL THEN
  SELECT state INTO running_state FROM site_usage.builds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND hour_start=NEW.hour_start AND generation=running_g;
  IF running_state IS DISTINCT FROM 'building' THEN RAISE EXCEPTION 'running generation not building' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NULL;
 END $heads$;
CREATE CONSTRAINT TRIGGER check_hour_heads AFTER INSERT OR UPDATE ON site_usage.hour_state DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION site_usage.check_hour_heads();
CREATE CONSTRAINT TRIGGER check_build_heads AFTER INSERT OR UPDATE ON site_usage.builds DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION site_usage.check_hour_heads();

CREATE FUNCTION site_usage.seed_directory_payload() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $payload$
 BEGIN
 IF TG_TABLE_NAME='directory_runs' THEN
  INSERT INTO site_usage.directory_payload_state(site_id,source_epoch,term,seq) VALUES(NEW.site_id,NEW.source_epoch,NEW.term,NEW.seq);
 ELSE
  UPDATE site_usage.directory_payload_state SET published_at=coalesce(published_at,clock_timestamp()) WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq;
 END IF;
 RETURN NEW;
 END $payload$;
CREATE TRIGGER seed_directory_payload AFTER INSERT ON site_usage.directory_runs FOR EACH ROW EXECUTE FUNCTION site_usage.seed_directory_payload();
CREATE TRIGGER publish_directory_payload AFTER INSERT OR UPDATE ON site_usage.directory_head FOR EACH ROW EXECUTE FUNCTION site_usage.seed_directory_payload();
CREATE FUNCTION site_usage.guard_directory_payload() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $payload$
 DECLARE run_status text; terminal_at timestamptz;
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'payload metadata is permanent' USING ERRCODE='23514'; END IF;
 IF ROW(NEW.site_id,NEW.source_epoch,NEW.term,NEW.seq) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.term,OLD.seq)
  OR OLD.evidence_ref IS NOT NULL AND NEW.evidence_ref IS DISTINCT FROM OLD.evidence_ref
  OR OLD.published_at IS NOT NULL AND NEW.published_at IS DISTINCT FROM OLD.published_at
  OR NEW.published_at IS DISTINCT FROM OLD.published_at AND pg_trigger_depth()<2 THEN
  RAISE EXCEPTION 'payload proof immutable' USING ERRCODE='23514'; END IF;
 IF NEW.state=OLD.state THEN RETURN NEW; END IF;
 IF OLD.state='intact' AND NEW.state='purging' THEN
  SELECT status,finished_at INTO run_status,terminal_at FROM site_usage.directory_runs WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq;
  IF run_status NOT IN ('accepted','rejected') OR terminal_at IS NULL OR terminal_at>clock_timestamp()-interval '24 hours'
   OR NEW.evidence_ref IS NULL OR run_status='accepted' AND NEW.published_at IS NULL
   OR EXISTS(SELECT 1 FROM site_usage.directory_head WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq)
   OR EXISTS(SELECT 1 FROM site_usage.directory_holds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND (term,seq)>=(NEW.term,NEW.seq) AND released_at IS NULL) THEN
   RAISE EXCEPTION 'directory payload protected' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 -- No chunk DELETE path or purge completion in this phase.
 RAISE EXCEPTION 'unsupported payload transition' USING ERRCODE='23514';
 END $payload$;
CREATE TRIGGER guard_directory_payload BEFORE UPDATE OR DELETE ON site_usage.directory_payload_state FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_payload();
REVOKE ALL ON site_usage.hour_state,site_usage.builds,site_usage.build_holds,site_usage.directory_holds,site_usage.directory_payload_state FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_hold(),site_usage.guard_build(),site_usage.guard_hour_state(),site_usage.check_hour_heads(),site_usage.seed_directory_payload(),site_usage.guard_directory_payload() FROM PUBLIC;
