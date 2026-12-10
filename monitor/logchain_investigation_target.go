package monitor

import "errors"

func (m *Monitor) validateInvestigationTarget(in logChainInvestigationInput, rows []LogChainRow, complete bool) error {
	if !complete {
		return errors.New("源日志候选读取未完成；保留当前行结论，完成读取后续查")
	}
	for _, row := range rows {
		if row.ID != in.SourceLogID {
			continue
		}
		facts := logChainRowDiagnosticFacts(row)
		if in.UserID > 0 && row.UserID != in.UserID {
			return errors.New("选定源日志的客户身份与本次请求不符，请刷新后重试")
		}
		if row.RequestID != in.NewAPIRequestID || row.CreatedAt != in.SourceCreatedAt || m.logChainDiagnosticReference(row) != in.DiagnosticRef ||
			(in.ChannelID > 0 && row.ChannelID != in.ChannelID) || (in.AttemptID != "" && facts.value("attempt_id") != in.AttemptID) || (in.RetryAttempt != "" && facts.value("retry_attempt") != in.RetryAttempt) {
			return errors.New("当前日志的请求、渠道或尝试身份已变化，请刷新后重试")
		}
		return nil
	}
	return errors.New("当前源日志不在完整候选范围中；未将其他重试替代为当前日志")
}
