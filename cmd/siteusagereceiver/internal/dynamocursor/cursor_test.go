package dynamocursor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var errLost = errors.New("synthetic lost response")

// fakeTable applies the two condition expressions this package sends.
type fakeTable struct {
	items    map[string]map[string]types.AttributeValue
	loseNext bool
}

func sv(v types.AttributeValue) string {
	switch x := v.(type) {
	case *types.AttributeValueMemberS:
		return x.Value
	case *types.AttributeValueMemberN:
		return x.Value
	}
	return ""
}

func (f *fakeTable) id(k map[string]types.AttributeValue) string { return sv(k["source"]) }

func (f *fakeTable) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if !aws.ToBool(in.ConsistentRead) {
		return nil, errors.New("cursor read must be consistent")
	}
	return &dynamodb.GetItemOutput{Item: f.items[f.id(in.Key)]}, nil
}

func (f *fakeTable) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if aws.ToString(in.ConditionExpression) != "attribute_not_exists(#s)" {
		return nil, errors.New("unconditional put")
	}
	if _, ok := f.items[f.id(in.Item)]; ok {
		return nil, &types.ConditionalCheckFailedException{}
	}
	f.items[f.id(in.Item)] = in.Item
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeTable) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	item, ok := f.items[f.id(in.Key)]
	v := in.ExpressionAttributeValues
	if aws.ToString(in.ConditionExpression) != "#c = :from AND #g = :gen" {
		return nil, errors.New("unconditional update")
	}
	if !ok || sv(item["cursor"]) != sv(v[":from"]) || sv(item["generation"]) != sv(v[":gen"]) {
		return nil, &types.ConditionalCheckFailedException{}
	}
	item["cursor"], item["generation"], item["last_batch"], item["updated"] = v[":to"], v[":next"], v[":id"], v[":now"]
	if f.loseNext {
		f.loseNext = false
		return nil, errLost
	}
	return &dynamodb.UpdateItemOutput{}, nil
}

func binding() siteusage.Binding {
	return siteusage.Binding{Site: siteusage.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage", ShardID: 0}
}

var batchA, batchB = strings.Repeat("a", 64), strings.Repeat("b", 64)

func newStore(t *testing.T) (*Store, *fakeTable) {
	t.Helper()
	f := &fakeTable{items: map[string]map[string]types.AttributeValue{}}
	s, err := New(f, "cursor-table")
	if err != nil {
		t.Fatal(err)
	}
	return s, f
}

func assertState(t *testing.T, s *Store, b siteusage.Binding, cursor string, gen uint64) {
	t.Helper()
	st, err := s.Read(t.Context(), b)
	if err != nil || st.Cursor != cursor || st.Generation != gen {
		t.Fatalf("got %+v %v, want %s/%d", st, err, cursor, gen)
	}
}

func TestSeedOnceAndRequireSeed(t *testing.T) {
	s, _ := newStore(t)
	ctx := t.Context()
	if _, err := s.Read(ctx, binding()); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("unseeded cursor readable", err)
	}
	if err := s.Seed(ctx, binding(), "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Seed(ctx, binding(), "z"); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("seed replaced cursor", err)
	}
	other := binding()
	other.Project = "another-hk-project"
	if _, err := s.Read(ctx, other); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("other project shares the cursor", err)
	}
	bad := binding()
	bad.Logstore = "hk-nginx"
	if err := s.Seed(ctx, bad, "a"); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("runtime-log store accepted", err)
	}
	assertState(t, s, binding(), "a", 0)
}

func TestAdvanceIsCompareAndSwapWithExactReplay(t *testing.T) {
	s, f := newStore(t)
	ctx := t.Context()
	if err := s.Seed(ctx, binding(), "a"); err != nil {
		t.Fatal(err)
	}
	f.loseNext = true
	if err := s.Advance(ctx, binding(), 0, "a", "b", batchA); !errors.Is(err, errLost) {
		t.Fatal("lost response hidden", err)
	}
	if err := s.Advance(ctx, binding(), 0, "a", "b", batchA); err != nil {
		t.Fatal("exact replay rejected", err)
	}
	if err := s.Advance(ctx, binding(), 0, "a", "b", batchB); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("different batch accepted on replay", err)
	}
	if err := s.Advance(ctx, binding(), 0, "a", "c", batchA); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("stale generation advanced", err)
	}
	if err := s.Advance(ctx, binding(), 1, "b", "b", batchB); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("no-op advance accepted", err)
	}
	if err := s.Advance(ctx, binding(), 1, "b", "c", "short"); !errors.Is(err, siteusage.ErrCheckpoint) {
		t.Fatal("malformed batch id accepted", err)
	}
	assertState(t, s, binding(), "b", 1)
}

func TestReceiverRunsOnDynamoCursor(t *testing.T) {
	s, _ := newStore(t)
	if err := s.Seed(t.Context(), binding(), "a"); err != nil {
		t.Fatal(err)
	}
	r := siteusage.Receiver{Source: idleSource{}, Checkpoint: s, Archive: noArchive{}}
	res, err := r.Step(t.Context(), binding())
	if err != nil || !res.Idle {
		t.Fatalf("idle step failed: %+v %v", res, err)
	}
	assertState(t, s, binding(), "a", 0)
}

type idleSource struct{}

func (idleSource) PullPage(_ context.Context, _ siteusage.Binding, cursor string, _ int) (siteusage.Page, error) {
	return siteusage.Page{NextCursor: cursor}, nil
}

type noArchive struct{}

func (noArchive) PutVerified(context.Context, string, []byte, string) error {
	return errors.New("unexpected write")
}
func (noArchive) FetchVerified(context.Context, string, string) ([]byte, error) {
	return nil, errors.New("unexpected read")
}
