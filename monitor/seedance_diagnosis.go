package monitor

import (
	"regexp"
	"slices"
	"strings"
)

type sdEvidence struct {
	RunID                                                string
	ID, CaseID, Source, Stage, Code, Finding, Identifier string
	Version, Observed, Created                           int64
	HTTP                                                 *int
}
type sdEvidenceInput struct {
	RunID                                                                           string `json:",omitempty"`
	Delivery, TaskStatus                                                            string
	Version, Observed                                                               int64
	Source, Stage, Code, Identifier, Text, RequestID, GatewayID, BusinessID, TaskID string
	HTTP                                                                            *int
}

var sdTraceFormat = regexp.MustCompile("^[a-zA-Z0-9_.:-]{1,128}$")

// Only a clean HTTP acknowledgement resolves a previous callback failure.
// Public codes are used on both write and read, including for legacy rows.
func sdCallback(http *int, code, identifier, finding string) (string, string) {
	if identifier == "mismatch" {
		return "ignored", "二级标识不匹配，未采信本次回调。"
	}
	if http != nil && *http >= 400 {
		return "failed", "回调 HTTP 失败，生成及客户下载须分别确认。"
	}
	ok := http != nil && *http/100 == 2
	switch sdPublicCode(code) {
	case "", "Success", "OK":
		if ok && (strings.Contains(finding, "错误") || strings.Contains(finding, "冲突") || strings.Contains(finding, "失败")) {
			return "conflict", "回调 HTTP 与已保存诊断冲突，不能确认送达。"
		}
		if ok {
			return "success", "回调 HTTP 已确认，下载及客户验证待核实。"
		}
	case "其他错误", "CustomerRetest", "UpstreamFeedback":
		return "unknown", "回调业务结果不明确，无法确认送达。"
	default:
		if ok {
			return "conflict", "回调 HTTP 与业务错误冲突，不能确认送达。"
		}
		return "failed", "回调返回明确业务错误。"
	}
	return "unknown", "缺少明确回调结果。"
}

func sdDiagnose(in sdEvidenceInput) (string, error) {
	if !slices.Contains([]string{"customer", "upstream", "internal"}, in.Source) || !slices.Contains([]string{"create", "lookup", "generation", "delivery", "callback", "auth", "network"}, in.Stage) || in.Observed <= 0 || len(in.Text) > 4096 || in.HTTP != nil && (*in.HTTP < 100 || *in.HTTP > 599) {
		return "", errWBInvalid
	}
	if !slices.Contains([]string{"unknown", "configured", "sent", "matched", "missing", "mismatch", "claimed"}, in.Identifier) {
		return "", errWBInvalid
	}
	if in.Code != "" && !sdTraceFormat.MatchString(in.Code) {
		return "", errWBInvalid
	}
	if in.Stage == "callback" {
		if sdTaskFailure(in.TaskStatus, in.Code) && (in.Code == "" || in.Code == "TaskFailed") {
			return "回调含任务失败信息，回调及任务结果须分别核实，证据冲突待核。", nil
		}
		_, message := sdCallback(in.HTTP, in.Code, in.Identifier, "")
		return message, nil
	}
	if in.Code == "NetworkAuthorizationPending" {
		return "反馈称网络授权待核，须核对 Monitor 实际发送记录。", nil
	}
	if in.Identifier != "mismatch" && (in.HTTP == nil || *in.HTTP != 429) && in.Stage != "delivery" {
		if msg := sdDiagnosticReason(in.Code); msg != "" {
			return msg, nil
		}
	}
	s := strings.ToLower(in.Code + " " + in.Text)
	switch {
	case (in.HTTP == nil || *in.HTTP != 429) && (in.Code == "" || in.Code == "AuthenticationError") && strings.Contains(s, "authenticationerror") && strings.Contains(s, "api key status is not active"):
		return "本次鉴权提示 Key 未激活。停用原因未知，请按请求时间与追踪号核查启停及审核记录。", nil
	case in.Code == "RateLimitExceeded" && (in.HTTP == nil || *in.HTTP != 429):
		return "本次请求被限流，不能据此认定任务已排队。", nil

	case in.HTTP != nil && *in.HTTP == 429 && in.Code == "ConcurrencyLimitExceeded":
		return "本次返回明确指向并发上限，请核对在途任务和约定并发。", nil
	case in.HTTP != nil && *in.HTTP == 429 && in.Stage == "lookup":
		return "本次查询受限，请按查询配额退避。不能据此认定创建失败。", nil
	case in.HTTP != nil && *in.HTTP == 429 && in.Stage == "create":
		return "本次创建受限，需核对创建频率和在途并发，禁止盲目重发。", nil
	case in.HTTP != nil && *in.HTTP == 429:
		return "请求受限，请区分创建与查询频次、队列、预算及并发。", nil
	case in.Identifier == "mismatch":
		return "二级标识不匹配，任务结果未采信。", nil
	case in.Stage == "lookup" && in.HTTP != nil && *in.HTTP/100 == 2 && sdTaskFailure(in.TaskStatus, in.Code):
		return "本次查询成功，任务终态为 " + in.TaskStatus + "，生成未成功。", nil
	case in.HTTP != nil && (*in.HTTP == 403 || *in.HTTP == 404):
		return "核对返回方、项目权限、模型、任务时效和路由。", nil
	case in.HTTP != nil && *in.HTTP >= 400 || in.Code != "":
		return "明确错误响应，按返回方核对错误码和发生阶段，任务状态待查。", nil
	case in.Stage == "callback" || in.Stage == "delivery":
		return "请单独核查产物有效期、转存或回调，生成状态需另查。", nil
	case in.TaskStatus == "failed" || in.TaskStatus == "expired" || in.TaskStatus == "cancelled":
		return "任务终态为 " + in.TaskStatus + "，查询成功不能证明生成成功。", nil
	case in.TaskStatus == "succeeded" || in.TaskStatus == "running":
		return "任务状态为 " + in.TaskStatus + "，产物与客户交付需另查。", nil
	case in.TaskStatus == "queued" || in.TaskStatus == "" && strings.EqualFold(strings.TrimSpace(in.Text), "queued"):
		return "任务已排队，尚未证实失败或并发受限。", nil
	case in.Stage == "lookup" && in.HTTP != nil && *in.HTTP == 200:
		return "本次查询通过，需另核对历史任务的执行结果。", nil
	default:
		return "已记录该来源的反馈，尚无充分证据判定原因或恢复。", nil
	}
}
func sdTaskFailure(status, code string) bool {
	return (status == "failed" || status == "expired" || status == "cancelled") && (code == "" || code == "TaskFailed" || code == "ContentRejected")
}
func sdPublicCode(code string) string {
	switch code {
	case "AccessDenied", "AccountOverdueError", "OperationDenied.ServiceOverdue", "ModelNotOpen", "ModelAccessDenied", "ServiceNotOpen", "ProjectMismatch", "QueueFull", "NetworkTimeout", "TLSFailure", "DNSFailure", "TransportFailure", "KeyInactive", "IPRestriction", "NetworkAuthorizationPending", "Success", "OK", "AuthenticationError", "PermissionDenied", "NotFound", "InvalidParameter", "RateLimitExceeded", "ConcurrencyLimitExceeded", "TaskFailed", "ContentRejected", "Timeout", "UpstreamFeedback", "CustomerRetest", "":
		return code
	}
	return "其他错误"
}

// No provider-specific IP error is assumed from HTTP status alone. IPRestriction
// is a local classification of explicit evidence, never a permission grant.
func sdDiagnosticReason(code string) string {
	switch code {
	case "IPRestriction":
		return "疑似 IP 受限，需核对返回方、出口与上游检查点。"
	case "NetworkAuthorizationPending":
		return "Monitor 出口待核实，未发送。"
	case "AccountOverdueError":
		return "账户欠费提示，请核实账户与时间。"
	case "OperationDenied.ServiceOverdue":
		return "服务欠费提示，请核实服务状态。"
	case "ModelNotOpen":
		return "模型尚未开通。"
	case "ModelAccessDenied":
		return "模型资源授权不足。"
	case "ProjectMismatch":
		return "项目不匹配。"
	case "ServiceNotOpen":
		return "服务未开通。"
	case "QueueFull":
		return "队列容量受限。"
	case "KeyInactive":
		return "返回信息明确提示 Key 未激活，停用原因待核。"
	case "NetworkTimeout":
		return "网络超时，受理结果待核。"
	case "DNSFailure":
		return "域名解析失败。"
	case "TLSFailure":
		return "TLS 验证失败。"
	case "TransportFailure":
		return "网络传输失败，受理结果待核。"
	}
	return ""
}
