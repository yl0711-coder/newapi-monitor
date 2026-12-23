-- Additive correction. Previous migration bytes/receipts remain unchanged.
-- Lock order for directory work: writer_fence -> origin -> run -> producer ->
-- binding -> head. Freezing a producer/binding must not lock them in reverse.
CREATE FUNCTION site_usage.lock_directory_source(s text,e bigint,t bigint,b text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE ps text; bs text;
BEGIN
 SELECT state INTO ps FROM site_usage.directory_producers
  WHERE site_id=s AND source_epoch=e AND term=t AND binding_id=b FOR SHARE;
 SELECT state INTO bs FROM site_usage.bindings
  WHERE site_id=s AND source_epoch=e AND binding_id=b FOR SHARE;
 IF ps IS DISTINCT FROM 'active' OR bs IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION 'directory producer not active' USING ERRCODE='23514';
 END IF;
END $$;

CREATE FUNCTION site_usage.guard_directory_accept_lock() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF NEW.status='accepted' AND OLD.status='staging' THEN
  PERFORM site_usage.lock_directory_source(NEW.site_id,NEW.source_epoch,NEW.term,NEW.binding_id);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER directory_accept_lock BEFORE UPDATE ON site_usage.directory_runs
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_directory_accept_lock();

CREATE FUNCTION site_usage.guard_profile_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 -- Serialize even the very first head (there is no head row to lock yet).
 PERFORM 1 FROM site_usage.origins WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch FOR UPDATE;
 IF EXISTS(SELECT 1 FROM site_usage.directory_head WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch
   AND (term,seq)>=(NEW.term,NEW.seq)) THEN
  RAISE EXCEPTION 'old directory may record receipt only' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER directory_profile_publication BEFORE INSERT ON site_usage.profile_versions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_profile_publication();

CREATE OR REPLACE FUNCTION site_usage.guard_profile_commit() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM site_usage.directory_runs r JOIN site_usage.directory_head h
   USING(site_id,source_epoch,term,seq)
   WHERE r.site_id=NEW.site_id AND r.source_epoch=NEW.source_epoch AND r.term=NEW.term AND r.seq=NEW.seq AND r.status='accepted') THEN
  RAISE EXCEPTION 'profile commit requires published accepted directory' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION site_usage.guard_head_source() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE b text;
BEGIN
 PERFORM 1 FROM site_usage.origins WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch FOR UPDATE;
 IF TG_OP='INSERT' OR (NEW.term,NEW.seq) IS DISTINCT FROM (OLD.term,OLD.seq) THEN
  SELECT binding_id INTO b FROM site_usage.directory_runs
   WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND term=NEW.term AND seq=NEW.seq FOR SHARE;
  PERFORM site_usage.lock_directory_source(NEW.site_id,NEW.source_epoch,NEW.term,b);
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER directory_head_source BEFORE INSERT OR UPDATE ON site_usage.directory_head
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_head_source();

REVOKE ALL ON FUNCTION site_usage.lock_directory_source(text,bigint,bigint,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_directory_accept_lock() FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_profile_publication() FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_head_source() FROM PUBLIC;
