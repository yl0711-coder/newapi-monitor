-- Actor identity is a write policy, not a property of restored historical rows.
ALTER TABLE site_usage.auth_command_receipts DROP CONSTRAINT auth_command_receipts_actor_check;
-- Forced actor RLS continues to validate ordinary INSERT and actor-private reads.
-- COPY into a new isolated database restores history before policies/triggers.

CREATE OR REPLACE FUNCTION site_usage.guard_directory_payload() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $payload$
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
   OR EXISTS(SELECT 1 FROM site_usage.directory_holds WHERE site_id=NEW.site_id AND source_epoch=NEW.source_epoch AND ((term,seq)=(NEW.term,NEW.seq) OR run_status<>'rejected' OR EXISTS(SELECT 1 FROM site_usage.profile_versions pv WHERE (pv.site_id,pv.source_epoch,pv.term,pv.seq)=(NEW.site_id,NEW.source_epoch,NEW.term,NEW.seq))) AND (term,seq)>=(NEW.term,NEW.seq) AND released_at IS NULL) THEN
   RAISE EXCEPTION 'directory payload protected' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 -- No chunk DELETE path or purge completion in this phase.
 RAISE EXCEPTION 'unsupported payload transition' USING ERRCODE='23514';
 END $payload$;

