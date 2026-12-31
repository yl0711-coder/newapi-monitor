package monitor

import (
	"encoding/json"
	"fmt"
	"gorm.io/gorm"
	"sort"
)

func sdParentRun(db *gorm.DB, r sdRun) (sdRun, error) {
	var spec sdSpec
	var parent sdRun
	if json.Unmarshal([]byte(r.Summary), &spec) != nil || spec.Parent == "" {
		return parent, nil
	}
	err := db.Table("sd_run").Where("case_id=? AND id=?", r.CaseID, spec.Parent).Limit(1).Find(&parent).Error
	return parent, err
}

// Check the actual network record for every request, including the GET
// preceding a HEAD. A preview can establish intent but never execution.
type sdExecutedPath struct {
	Seq, Policy                         int64
	Action, Binding, Identity, Decision string
}

func sdExecutionChanges(db *gorm.DB, a, b sdRun) ([]string, error) {
	differences := map[string]bool{}
	names := map[string]string{"create": "创建", "lookup": "查询", "probe": "产物核验"}
	refs := map[string]sdExecutedPath{}
	seen := map[string]int{}
	for i, r := range []sdRun{a, b} {
		keys, err := sdRunConditions(db, r, differences, names)
		if err != nil {
			return nil, err
		}
		for action, key := range keys {
			seen[action]++
			if i == 0 {
				refs[action] = key
				continue
			}
			if base, ok := refs[action]; ok {
				sdPathDiff(differences, names[action], base, key)
			}
		}
	}
	for action := range names {
		if seen[action] != 2 && (action != "probe" || seen[action] != 0) {
			differences[names[action]+"实际执行证据不齐"] = true
		}
	}
	var result []string
	for text := range differences {
		result = append(result, text)
	}
	sort.Strings(result)
	return result, nil
}
func sdPathDiff(diff map[string]bool, label string, base, x sdExecutedPath) {
	if x.Identity != base.Identity {
		diff[label+"凭据或线路身份变化"] = true
	}
	if x.Binding != base.Binding {
		diff[label+"网络绑定变化"] = true
	}
	if x.Policy != base.Policy {
		diff[fmt.Sprintf("%s授权版本 v%d → v%d", label, base.Policy, x.Policy)] = true
	}
}
func sdRunConditions(db *gorm.DB, r sdRun, diff map[string]bool, names map[string]string) (map[string]sdExecutedPath, error) {
	var rows []sdExecutedPath
	err := db.Table("sd_network_evidence").Select("seq,action,policy,binding,identity,decision").Where("run=?", r.ID).Order("seq,action").Limit(513).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	actual := map[string]sdExecutedPath{}
	pre := map[string]sdExecutedPath{}
	type stepKey struct {
		seq    int64
		action string
	}
	executed := map[stepKey]bool{}
	if len(rows) > 512 {
		diff["执行记录超出核对范围"] = true
	}
	for _, x := range rows {
		label := names[x.Action]
		if x.Seq == 0 && x.Decision == "authorized" {
			pre[x.Action] = x
			continue
		}
		if x.Seq < 1 || x.Seq > r.Seq || label == "" || x.Policy < 1 || x.Binding == "" || x.Identity == "" || x.Decision != "verified" && x.Decision != "response" {
			diff[label+"执行证据不完整"] = true
			continue
		}
		executed[stepKey{x.Seq, x.Action}] = true
		if x.Action != "probe" {
			if baseline, ok := pre[x.Action]; ok {
				sdPathDiff(diff, label, baseline, x)
			} else {
				diff[label+"缺少预检依据"] = true
			}
		}
		if old, ok := actual[x.Action]; ok {
			sdPathDiff(diff, label, old, x)
		} else {
			actual[x.Action] = x
		}
	}
	var steps []struct {
		Seq, LookupSeq int64
		Phase, Status  string
	}
	if err := db.Table("sd_step s").Select("s.seq,s.phase,s.status,p.seq AS lookup_seq").Joins("LEFT JOIN sd_probe_lookup p ON p.run=s.run AND p.seq=s.seq").Where("s.run=? AND s.seq<=?", r.ID, r.Seq).Order("s.seq").Limit(513).Find(&steps).Error; err != nil {
		return nil, err
	}
	if int64(len(steps)) != r.Seq || len(steps) > 512 {
		diff["步骤历史不完整"] = true
	}
	for i, s := range steps {
		if s.Seq != int64(i+1) {
			diff["步骤历史不完整"] = true
		}
		if s.Phase == "probe" && s.LookupSeq != s.Seq {
			diff["产物前置查询结果缺失"] = true
		}
		if s.Phase == "local" {
			continue
		}
		if !executed[stepKey{s.Seq, s.Phase}] {
			diff[names[s.Phase]+"缺少实际网络证据"] = true
		}
		if s.Phase == "probe" && !executed[stepKey{s.Seq, "lookup"}] {
			diff["产物前置查询证据缺失"] = true
		}
	}
	return actual, nil
}
