CREATE INDEX ref_principal_agency_page ON ref_principal(agency_id,id);
UPDATE ref_control SET min_reader=6,min_writer=6 WHERE singleton=1;
