// Package dynamocursor stores the AWS receiver's SLS cursor in DynamoDB.
// It is separate from siteusage so Monitor never links the DynamoDB client.
package dynamocursor

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// API is the subset of the DynamoDB client used here; the role needs only
// GetItem, PutItem and UpdateItem on the one cursor table.
type API interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

// Store keeps one item per (project, logstore, shard). Every change is a
// conditional write, so two overlapping runs cannot both advance.
type Store struct {
	api   API
	table string
	now   func() time.Time
}

func New(api API, table string) (*Store, error) {
	if api == nil || table == "" || table != strings.TrimSpace(table) {
		return nil, siteusage.ErrCheckpoint
	}
	return &Store{api: api, table: table, now: time.Now}, nil
}

func key(b siteusage.Binding) map[string]types.AttributeValue {
	id := b.Project + "/" + b.Logstore + "/" + strconv.FormatInt(b.ShardID, 10)
	return map[string]types.AttributeValue{"source": &types.AttributeValueMemberS{Value: id}}
}

func validCursor(s string) bool {
	return s != "" && len(s) <= 4096 && !strings.ContainsAny(s, "\x00\r\n")
}

// Seed sets the first cursor once, chosen explicitly by an operator. It never
// replaces an existing cursor.
func (s *Store) Seed(ctx context.Context, b siteusage.Binding, cursor string) error {
	if !b.Valid() || !validCursor(cursor) {
		return siteusage.ErrCheckpoint
	}
	item := key(b)
	item["cursor"] = &types.AttributeValueMemberS{Value: cursor}
	item["generation"] = &types.AttributeValueMemberN{Value: "0"}
	item["last_batch"] = &types.AttributeValueMemberS{Value: "-"}
	item["updated"] = &types.AttributeValueMemberN{Value: strconv.FormatInt(s.now().Unix(), 10)}
	_, err := s.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(s.table), Item: item,
		ConditionExpression:      aws.String("attribute_not_exists(#s)"),
		ExpressionAttributeNames: map[string]string{"#s": "source"},
	})
	if conditionFailed(err) {
		return siteusage.ErrCheckpoint
	}
	return err
}

type state struct {
	cursor, lastBatch string
	generation        uint64
}

func (s *Store) read(ctx context.Context, b siteusage.Binding) (state, error) {
	out, err := s.api.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(s.table), Key: key(b), ConsistentRead: aws.Bool(true)})
	if err != nil {
		return state{}, err
	}
	if out == nil || len(out.Item) == 0 {
		return state{}, siteusage.ErrCheckpoint
	}
	cur, ok1 := out.Item["cursor"].(*types.AttributeValueMemberS)
	gen, ok2 := out.Item["generation"].(*types.AttributeValueMemberN)
	last, ok3 := out.Item["last_batch"].(*types.AttributeValueMemberS)
	if !ok1 || !ok2 || !ok3 || !validCursor(cur.Value) {
		return state{}, siteusage.ErrCheckpoint
	}
	g, err := strconv.ParseUint(gen.Value, 10, 63)
	if err != nil {
		return state{}, siteusage.ErrCheckpoint
	}
	return state{cursor: cur.Value, lastBatch: last.Value, generation: g}, nil
}

func (s *Store) Read(ctx context.Context, b siteusage.Binding) (siteusage.CursorState, error) {
	if !b.Valid() {
		return siteusage.CursorState{}, siteusage.ErrCheckpoint
	}
	st, err := s.read(ctx, b)
	if err != nil {
		return siteusage.CursorState{}, err
	}
	return siteusage.CursorState{Cursor: st.cursor, Generation: st.generation}, nil
}

// Advance moves the cursor only from the exact (cursor, generation) that was
// read. If the update was applied but its response lost, a retry with the
// same batch is acknowledged; anything else is a mismatch.
func (s *Store) Advance(ctx context.Context, b siteusage.Binding, gen uint64, from, to, id string) error {
	if !b.Valid() || gen >= 1<<62 || from == to || !validCursor(from) || !validCursor(to) || len(id) != 64 {
		return siteusage.ErrCheckpoint
	}
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: key(b),
		UpdateExpression:         aws.String("SET #c = :to, #g = :next, #l = :id, #u = :now"),
		ConditionExpression:      aws.String("#c = :from AND #g = :gen"),
		ExpressionAttributeNames: map[string]string{"#c": "cursor", "#g": "generation", "#l": "last_batch", "#u": "updated"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":to": &types.AttributeValueMemberS{Value: to}, ":from": &types.AttributeValueMemberS{Value: from},
			":gen":  &types.AttributeValueMemberN{Value: strconv.FormatUint(gen, 10)},
			":next": &types.AttributeValueMemberN{Value: strconv.FormatUint(gen+1, 10)},
			":id":   &types.AttributeValueMemberS{Value: id},
			":now":  &types.AttributeValueMemberN{Value: strconv.FormatInt(s.now().Unix(), 10)},
		},
	})
	if !conditionFailed(err) {
		return err
	}
	st, err := s.read(ctx, b)
	if err != nil {
		return err
	}
	if st.cursor == to && st.generation == gen+1 && st.lastBatch == id {
		return nil
	}
	return siteusage.ErrCheckpoint
}

func conditionFailed(err error) bool {
	var ccf *types.ConditionalCheckFailedException
	return errors.As(err, &ccf)
}

var _ siteusage.ReaderCheckpoint = (*Store)(nil)
