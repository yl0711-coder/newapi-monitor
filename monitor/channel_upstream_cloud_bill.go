package monitor

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// Volcengine and Tencent Cloud are cloud vendors: both authenticate with a key
// pair and expose CNY bills, so account handling is shared here.

type upstreamUsageWindowFetch func(context.Context, int64, int64, *upstreamUsageRequestPacer) (upstreamUsageResult, error)

func cloudBillAccountPrefix(provider string) string {
	if provider == upstreamProviderTencent {
		return "tencent:"
	}
	return "volc:"
}

// connectCloudBill builds a submitted credential. The balance call proves the
// key pair and returns the vendor's account ID.
func connectCloudBill(ctx context.Context, client *http.Client, in channelUpstreamSaveInput) (any, int64, error) {
	if in.Provider == upstreamProviderTencent {
		cred := tencentCredential{SecretID: in.AccessKeyID, SecretKey: in.SecretAccessKey}
		_, accountID, err := readTencentBalance(ctx, client, cred)
		return cred, accountID, err
	}
	cred := volcengineCredential{AccessKeyID: in.AccessKeyID, SecretAccessKey: in.SecretAccessKey}
	_, accountID, err := readVolcengineBalance(ctx, client, cred)
	return cred, accountID, err
}

func (m *Monitor) cloudBillUsageSync(row ChannelUpstreamAccount, credential any) (upstreamUsageWindowFetch, error) {
	client := m.channelUpstreamUsageHTTPClient()
	switch cred := credential.(type) {
	case volcengineCredential:
		if row.Provider != upstreamProviderVolcengine {
			return nil, errVolcengineCredentialMismatch
		}
		return func(ctx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return fetchVolcengineUsageWindow(ctx, client, row, cred, from, to, pacer)
		}, nil
	case tencentCredential:
		if row.Provider != upstreamProviderTencent {
			return nil, fmt.Errorf("腾讯云凭据与供应商不匹配")
		}
		return func(ctx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return m.fetchTencentUsageWindow(ctx, client, row, cred, from, to, pacer)
		}, nil
	}
	return nil, fmt.Errorf("云账单凭据格式无效")
}

// fetchCloudBillFirstPage reads one bill page covering the given day, to check
// access without publishing anything.
func fetchCloudBillFirstPage(ctx context.Context, client *http.Client, credential any, dayTs int64, pacer *upstreamUsageRequestPacer) error {
	day := time.Unix(dayTs, 0).In(cstLocation)
	switch cred := credential.(type) {
	case volcengineCredential:
		_, err := fetchVolcengineBillPage(ctx, client, cred, day, 0, pacer)
		return err
	case tencentCredential:
		_, err := fetchTencentBillPage(ctx, client, cred, day.Format("2006-01"), tencentTokenHubProduct, 0, pacer)
		return err
	}
	return errDiagnosticShape
}

func readCloudBillBalance(ctx context.Context, client *http.Client, credential any) error {
	var err error
	switch cred := credential.(type) {
	case volcengineCredential:
		_, _, err = readVolcengineBalance(ctx, client, cred)
	case tencentCredential:
		_, _, err = readTencentBalance(ctx, client, cred)
	default:
		return errDiagnosticShape
	}
	return err
}

func probeCloudBill(ctx context.Context, client *http.Client, credential any, task string, day int64, pacer *upstreamUsageRequestPacer) error {
	switch task {
	case "balance":
		return readCloudBillBalance(ctx, client, credential)
	case "usage", "usage_history":
		return fetchCloudBillFirstPage(ctx, client, credential, day, pacer)
	}
	return errDiagnosticShape
}

func cloudBillDiagnostic(ctx context.Context, client *http.Client, credential any, dayFrom int64, pacer *upstreamUsageRequestPacer) (balance, usage func() error, scope string, check upstreamDiagnosticCheck) {
	balance = func() error { return readCloudBillBalance(ctx, client, credential) }
	usage = func() error { return fetchCloudBillFirstPage(ctx, client, credential, dayFrom, pacer) }
	if _, ok := credential.(tencentCredential); ok {
		return balance, usage, "昨日所在月份的 TokenHub 账单明细首页", upstreamDiagnosticCheck{Name: "金额口径", Status: "ok", Code: "cny_real_cost", Message: "余额为可用余额，消费为 TokenHub 账单的优惠后总价（人民币），按小时汇总", Action: "腾讯云出账有延迟，最近约 8 小时不显示，24 小时内显示为待结算；账单没有请求次数。"}
	}
	return balance, usage, "昨日账单明细首页", upstreamDiagnosticCheck{Name: "金额口径", Status: "ok", Code: "cny_payable_amount", Message: "余额为可用余额，消费为账单应付金额（人民币），按自然日汇总", Action: "账单有延迟，最近一天显示为待结算；火山不提供逐笔请求明细，只能按天与 new-api 对账。"}
}
