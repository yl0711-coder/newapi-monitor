package monitor

// Schema only. Keep the rc.8 migration contract and historical rows intact for
// rollback. No application code should read or populate these retired tables.
type InfraAsset struct {
	ID             string `gorm:"primaryKey;size:64" json:"id"`
	Identity       string `gorm:"uniqueIndex;size:1024" json:"identity"`
	Scope          string `gorm:"index;size:512" json:"-"`
	Resource       string `gorm:"index;size:253" json:"resource"`
	Parent         string `gorm:"size:253" json:"parent,omitempty"`
	Kind           string `gorm:"size:32" json:"kind"`
	Platform       string `gorm:"size:32" json:"platform"`
	State          string `gorm:"index;size:16" json:"state"`
	CloudState     string `gorm:"size:32" json:"cloud_state"`
	FirstSeen      int64  `json:"first_seen"`
	LastDiscovered int64  `json:"last_discovered"`
	LastChecked    int64  `json:"last_checked"`
	LastLive       int64  `json:"last_live"`
	LastReport     int64  `json:"last_report"`
	LastSampleAt   int64  `json:"last_sample_at"`
	ArchivedAt     int64  `json:"archived_at"`
	RemovedAt      int64  `json:"removed_at"`
	Revision       int64  `json:"revision"`
}

type InfraAssetAudit struct {
	ID       uint64 `gorm:"primaryKey"`
	AssetID  string `gorm:"index;size:64"`
	Action   string `gorm:"size:16"`
	Actor    string `gorm:"size:128"`
	At       int64
	Revision int64
}

// A scope watermark avoids rewriting every missing historical task merely to
// record a successful scan. It also rejects older complete scan results.
type InfraAssetScope struct {
	Scope       string `gorm:"primaryKey;size:512"`
	LastChecked int64
}

type InfraSample struct {
	BucketTs int64  `gorm:"primaryKey;autoIncrement:false;index:idx_infra_bucket;index:idx_infra_key_bucket,priority:4"`
	Resource string `gorm:"primaryKey;size:128;index:idx_infra_key_bucket,priority:1"` // 资源名,如 Database-NexusAPI
	RType    string `gorm:"primaryKey;size:16;column:rtype;index:idx_infra_key_bucket,priority:2"`
	Metric   string `gorm:"primaryKey;size:48;index:idx_infra_key_bucket,priority:3"`
	Value    float64
}

// HostContainerSnapshot 保存 HostAgent 显式白名单内的当前容器状态。
// 这是覆盖式快照而非高频历史，避免本地库随时间增长；不含任何 Docker 敏感配置。
type HostContainerSnapshot struct {
	Node         string `gorm:"primaryKey;size:128"`
	Name         string `gorm:"primaryKey;size:128"`
	State        string `gorm:"size:16"`
	Health       string `gorm:"size:16"`
	RestartCount int
	LastSeen     int64 `gorm:"index"`
}
