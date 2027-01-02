package monitor

import "gorm.io/gorm"

// Routes and credentials are immutable versioned snapshots. Binding periods are
// half open. No account or wallet identity is inferred from a display name.
func migrateSeedance(db *gorm.DB) error {
	return wbMigrate(db, []string{
		"CREATE TABLE IF NOT EXISTS sd_probe_lookup(run TEXT,seq INTEGER,at INTEGER,status TEXT,http INTEGER,code TEXT,trace TEXT,elapsed_ms INTEGER,identifier TEXT,PRIMARY KEY(run,seq))",
		"CREATE TABLE IF NOT EXISTS sd_egress_revision(binding TEXT PRIMARY KEY,env TEXT,role TEXT,revision TEXT,route TEXT,checkpoint TEXT,target TEXT,action TEXT,observed INTEGER,expires INTEGER,proof TEXT,actor TEXT,addresses TEXT)",
		"CREATE TABLE IF NOT EXISTS sd_ip_policy(env TEXT,customer TEXT,delivery TEXT,version INTEGER,action TEXT,revision INTEGER,binding TEXT,credential TEXT,created INTEGER,expires INTEGER,state TEXT,actor TEXT,confirmed INTEGER,reviewer TEXT,receipt TEXT,boot TEXT,PRIMARY KEY(env,customer,delivery,version,action,revision))",
		"CREATE INDEX IF NOT EXISTS sd_ip_expiry ON sd_ip_policy(env,state,expires)",
		"CREATE TABLE IF NOT EXISTS sd_ip_address(delivery TEXT,version INTEGER,action TEXT,revision INTEGER,owner TEXT,digest TEXT,mask TEXT,cipher TEXT,PRIMARY KEY(delivery,version,action,revision,owner,digest))",
		"CREATE TABLE IF NOT EXISTS sd_network_evidence(run TEXT,seq INTEGER,action TEXT,env TEXT,checkpoint TEXT,target TEXT,route TEXT,revision TEXT,policy INTEGER,binding TEXT,identity TEXT,mask TEXT,decision TEXT,at INTEGER,PRIMARY KEY(run,seq,action))",
		"CREATE INDEX IF NOT EXISTS sd_network_binding ON sd_network_evidence(binding,policy,decision,at)",
		"CREATE TABLE IF NOT EXISTS sd_customer(env TEXT,customer TEXT,verified_by TEXT,verified_at INTEGER,PRIMARY KEY(env,customer))",
		"CREATE TABLE IF NOT EXISTS sd_grant(env TEXT,actor TEXT,customer TEXT,actions TEXT,expires INTEGER,version INTEGER, PRIMARY KEY(env,actor,customer))",
		"CREATE TABLE IF NOT EXISTS sd_delivery(id TEXT PRIMARY KEY,env TEXT,customer TEXT,alias TEXT,version INTEGER,paused INTEGER,created INTEGER, UNIQUE(env,customer,alias))",
		"CREATE INDEX IF NOT EXISTS sd_delivery_page ON sd_delivery(env,customer,created,id)",
		"CREATE TABLE IF NOT EXISTS sd_route_version(delivery TEXT,version INTEGER,provider TEXT,account TEXT,project TEXT,model TEXT,origin TEXT,protocol TEXT,identifier TEXT,concurrency INTEGER,PRIMARY KEY(delivery,version))",
		"CREATE TABLE IF NOT EXISTS sd_binding(delivery TEXT,version INTEGER,external_ref TEXT,subject TEXT,pool TEXT,start INTEGER,end INTEGER,verified INTEGER,PRIMARY KEY(delivery,version))",
		"CREATE INDEX IF NOT EXISTS sd_binding_period ON sd_binding(external_ref,start,end)",
		"CREATE TABLE IF NOT EXISTS sd_credential_version(delivery TEXT,version INTEGER,purpose TEXT,key_version TEXT,cipher TEXT,revoked INTEGER,PRIMARY KEY(delivery,version,purpose))",
		"CREATE TABLE IF NOT EXISTS sd_case(id TEXT PRIMARY KEY,delivery TEXT,version INTEGER,occurred INTEGER,zone TEXT,last_ok INTEGER,operation TEXT,impact TEXT,expected TEXT,created INTEGER,actor TEXT)",
		"CREATE INDEX IF NOT EXISTS sd_case_page ON sd_case(delivery,occurred,id)",
		"CREATE TABLE IF NOT EXISTS sd_evidence(id TEXT PRIMARY KEY,case_id TEXT,version INTEGER,source TEXT,observed INTEGER,stage TEXT,http INTEGER,code TEXT,finding TEXT,identifier TEXT,trace TEXT,actor TEXT,created INTEGER)",
		"CREATE TABLE IF NOT EXISTS sd_evidence_run(evidence TEXT PRIMARY KEY, run TEXT NOT NULL)",
		"CREATE INDEX IF NOT EXISTS sd_feedback ON sd_evidence_run(run,evidence)",
		"CREATE INDEX IF NOT EXISTS sd_ev_page ON sd_evidence(case_id,observed,id)",
		"CREATE TABLE IF NOT EXISTS sd_run(id TEXT PRIMARY KEY,case_id TEXT,version INTEGER,actor TEXT,intent TEXT,mode TEXT,summary TEXT,digest TEXT,nonce TEXT,created INTEGER,expires INTEGER,state TEXT,task TEXT,next_poll INTEGER,deadline INTEGER,lease TEXT,seq INTEGER,artifact INTEGER, UNIQUE(case_id,intent))",
		"CREATE INDEX IF NOT EXISTS sd_run_poll ON sd_run(state,next_poll,id)",
		"CREATE INDEX IF NOT EXISTS sd_run_page ON sd_run(case_id,created,id)",
		"CREATE TABLE IF NOT EXISTS sd_step(run TEXT,seq INTEGER,at INTEGER,phase TEXT,status TEXT,http INTEGER,code TEXT,trace TEXT,elapsed_ms INTEGER,identifier TEXT,PRIMARY KEY(run,seq))",
		"UPDATE sd_run SET state='pending_lookup' WHERE state='accepted' AND mode='external'",
		"CREATE TABLE IF NOT EXISTS sd_budget_hold(run TEXT PRIMARY KEY,env TEXT,payer TEXT,period INTEGER,currency TEXT,amount INTEGER,state TEXT,proof TEXT)",
		"CREATE INDEX IF NOT EXISTS sd_daily ON sd_budget_hold(env,period,state)",
		"CREATE INDEX IF NOT EXISTS sd_hold_period ON sd_budget_hold(env,payer,period,currency)",
		"CREATE TABLE IF NOT EXISTS sd_audit(id TEXT PRIMARY KEY,env TEXT,customer TEXT,actor TEXT,action TEXT,object TEXT,version INTEGER,at INTEGER,result TEXT)",
		"CREATE INDEX IF NOT EXISTS sd_audit_scope ON sd_audit(env,customer,at)",
	})
}
