// Command siteusagereceiver is the AWS Lambda that moves Hong Kong usage
// records from Aliyun SLS into a private S3 prefix, advancing its own
// DynamoDB cursor only after each archived batch has been read back.
// Monitor imports from S3 separately. Build for provided.al2023:
//
//	GOOS=linux GOARCH=arm64 go build -tags lambda.norpc -o bootstrap ./cmd/siteusagereceiver
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/yl0711-coder/newapi-monitor/cmd/siteusagereceiver/internal/dynamocursor"
	"github.com/yl0711-coder/newapi-monitor/cmd/siteusagereceiver/internal/slssource"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// settings come only from the function's environment; the SLS key pair is
// read from Secrets Manager at each invocation and never logged.
type settings struct {
	secretARN, endpoint, project, bucket, table string
}

func loadSettings(getenv func(string) string) (settings, error) {
	s := settings{
		secretARN: getenv("SITE_USAGE_SLS_SECRET_ARN"), endpoint: getenv("SITE_USAGE_SLS_ENDPOINT"),
		project: getenv("SITE_USAGE_SLS_PROJECT"), bucket: getenv("SITE_USAGE_BUCKET"), table: getenv("SITE_USAGE_CURSOR_TABLE"),
	}
	for _, v := range []string{s.secretARN, s.endpoint, s.project, s.bucket, s.table} {
		if v == "" || v != strings.TrimSpace(v) {
			return settings{}, errors.New("receiver configuration incomplete")
		}
	}
	b := siteusage.Binding{Site: siteusage.HongKongSite, Project: s.project, Logstore: "hk-usage"}
	if !b.Valid() || !strings.HasPrefix(s.secretARN, "arn:aws:secretsmanager:") {
		return settings{}, errors.New("receiver configuration invalid")
	}
	return s, nil
}

type slsSecret struct {
	AccessKeyID     string `json:"access_key_id"`
	AccessKeySecret string `json:"access_key_secret"`
}

func build(ctx context.Context, s settings) (deps, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRetryMaxAttempts(2))
	if err != nil {
		return deps{}, err
	}
	out, err := secretsmanager.NewFromConfig(cfg).GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String(s.secretARN)})
	if err != nil {
		return deps{}, fmt.Errorf("read SLS secret: %w", err)
	}
	var key slsSecret
	if json.Unmarshal([]byte(aws.ToString(out.SecretString)), &key) != nil {
		return deps{}, errors.New("SLS secret is not the expected JSON")
	}
	client, err := slssource.NewClient(s.endpoint, key.AccessKeyID, key.AccessKeySecret)
	if err != nil {
		return deps{}, err
	}
	src, err := slssource.New(client)
	if err != nil {
		return deps{}, err
	}
	cur, err := dynamocursor.New(dynamodb.NewFromConfig(cfg), s.table)
	if err != nil {
		return deps{}, err
	}
	arc, err := siteusage.NewS3Archive(s3.NewFromConfig(cfg), s.bucket)
	if err != nil {
		return deps{}, err
	}
	return deps{project: s.project, source: src, cursor: cur, archive: arc, snapshots: arc, now: time.Now}, nil
}

func invoke(ctx context.Context, raw json.RawMessage) (any, error) {
	s, err := loadSettings(os.Getenv)
	if err != nil {
		return nil, err
	}
	d, err := build(ctx, s)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	result, err := handle(ctx, raw, d)
	line, _ := json.Marshal(map[string]any{"result": result, "ok": err == nil, "ms": time.Since(started).Milliseconds()})
	fmt.Println(string(line))
	return result, err
}

func main() { lambda.Start(invoke) }
