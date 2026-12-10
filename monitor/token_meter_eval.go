package monitor

import (
	_ "embed"
	"encoding/json"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Only projections of the approved, self-authored archive are embedded.
// The original bodies, access headers and provider request IDs stay offline.
//
//go:embed token_meter_eval_cases.json
var tokenMeterEvalArchive []byte

type tokenMeterEvalEvidence struct {
	CaseID        string `json:"case_id"`
	TestedAt      string `json:"tested_at"`
	EvidenceScope string `json:"evidence_scope"`
	metering.FixedEval
}

type TokenMeterEvalCase struct {
	CaseID       string `gorm:"primaryKey"`
	Model        string
	Protocol     string
	Supplier     string
	EvidenceJSON string
}

func seedTokenMeterEvalCases(tx *gorm.DB) error {
	var records []struct {
		tokenMeterEvalEvidence
		Supplier string `json:"supplier"`
	}
	if err := json.Unmarshal(tokenMeterEvalArchive, &records); err != nil {
		return err
	}
	rows := make([]TokenMeterEvalCase, 0, len(records))
	for _, record := range records {
		evidence, err := json.Marshal(record.tokenMeterEvalEvidence)
		if err != nil {
			return err
		}
		rows = append(rows, TokenMeterEvalCase{CaseID: record.CaseID, Model: record.Model, Protocol: record.Protocol,
			Supplier: record.Supplier, EvidenceJSON: string(evidence)})
	}
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "case_id"}},
		DoUpdates: clause.AssignmentColumns([]string{"model", "protocol", "supplier", "evidence_json"}),
		Where:     clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "model<>excluded.model OR protocol<>excluded.protocol OR supplier<>excluded.supplier OR evidence_json<>excluded.evidence_json"}}},
	}).Create(&rows).Error
}

// The internal detail may show same-model context. An export must pass its
// authorized supplier; an unverified archive endpoint is internal-only.
func tokenMeterEvalCases(db *gorm.DB, model, protocol, supplier string) ([]tokenMeterEvalEvidence, error) {
	result := []tokenMeterEvalEvidence{}
	if model == "" || protocol != "messages" {
		return result, nil
	}
	q := db.Where("model=? AND protocol=?", model, protocol)
	if supplier != "" {
		q = q.Where("supplier=?", supplier)
	}
	var rows []TokenMeterEvalCase
	if err := q.Order("case_id").Limit(10).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		var item tokenMeterEvalEvidence
		if err := json.Unmarshal([]byte(row.EvidenceJSON), &item); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, nil
}
