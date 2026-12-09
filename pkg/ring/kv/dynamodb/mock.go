package dynamodb

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/cortexproject/cortex/pkg/ring/kv/codec"
	"github.com/cortexproject/cortex/pkg/util/backoff"
)

const (
	// inMemoryTableName is the table the in-memory client serves.
	inMemoryTableName = "in-memory"

	// versionedWriteCondition is the only condition expression dynamodb.go writes.
	versionedWriteCondition = "attribute_not_exists(version) OR version = :v"

	// versionedWriteValue is the placeholder in versionedWriteCondition.
	versionedWriteValue = ":v"

	// Cancellation reason codes TransactWriteItems reports per item.
	cancellationReasonNone                   = "None"
	cancellationReasonConditionalCheckFailed = "ConditionalCheckFailed"
)

// NewInMemoryClient makes a DynamoDB KV client backed by an in-memory table. The
// real dynamodbKV and the CAS loop in client.go run: only the AWS API underneath
// is faked. Every read here is strongly consistent, so no test over the fake can
// show a compare-and-swap reading a stale ring.
func NewInMemoryClient(codec codec.Codec, logger log.Logger, registerer prometheus.Registerer) (*Client, io.Closer) {
	return NewInMemoryClientWithConfig(codec, inMemoryConfig(), inMemoryBackoff(), logger, registerer)
}

// NewInMemoryClientWithConfig makes an in-memory client with the given config
// and CAS backoff.
func NewInMemoryClientWithConfig(cc codec.Codec, cfg Config, backoffConfig backoff.Config, logger log.Logger, registerer prometheus.Registerer) (*Client, io.Closer) {
	clients, closer := NewInMemoryClientsWithConfig(1, cc, cfg, backoffConfig, logger, registerer)
	return clients[0], closer
}

// NewInMemoryClientsWithConfig makes count in-memory clients over one table,
// sharing one set of metrics. Each keeps its own cache of what it last read, so
// LastUpdateTime answers from that client's own reads.
func NewInMemoryClientsWithConfig(count int, cc codec.Codec, cfg Config, backoffConfig backoff.Config, logger log.Logger, registerer prometheus.Registerer) ([]*Client, io.Closer) {
	table := &inMemoryTable{items: map[dynamodbKey]map[string]types.AttributeValue{}}
	ddbMetrics := newDynamoDbMetrics(registerer)

	clients := make([]*Client, 0, count)
	for range count {
		var kv dynamoDbClient = dynamodbInstrumentation{
			kv: dynamodbKV{
				ddbClient: table,
				logger:    logger,
				tableName: aws.String(cfg.TableName),
				ttlValue:  cfg.TTL,
			},
			ddbMetrics: ddbMetrics,
		}
		if cfg.Timeout > 0 {
			kv = newDynamodbKVWithTimeout(kv, cfg.Timeout)
		}

		clients = append(clients, &Client{
			kv:             kv,
			codec:          cc,
			logger:         ddbLog(logger),
			ddbMetrics:     ddbMetrics,
			pullerSyncTime: cfg.PullerSyncTime,
			staleData:      make(map[string]staleData),
			backoffConfig:  backoffConfig,
		})
	}

	return clients, closerFunc(func() error { return nil })
}

// inMemoryConfig returns the config NewInMemoryClient uses.
func inMemoryConfig() Config {
	return Config{
		TableName:      inMemoryTableName,
		PullerSyncTime: 10 * time.Millisecond,
		MaxCasRetries:  maxCasRetries,
		Timeout:        time.Minute,
	}
}

// inMemoryBackoff returns the CAS backoff NewInMemoryClient uses.
func inMemoryBackoff() backoff.Config {
	return backoff.Config{
		MinBackoff: time.Millisecond,
		MaxBackoff: 10 * time.Millisecond,
		MaxRetries: 100,
	}
}

type closerFunc func() error

func (c closerFunc) Close() error {
	return c()
}

// inMemoryTable is a DynamoDB table held in memory: one item per primary and
// sort key pair. A TTL attribute is stored like any other and nothing expires.
type inMemoryTable struct {
	mtx   sync.Mutex
	items map[dynamodbKey]map[string]types.AttributeValue
}

// Query implements the key conditions dynamodb.go builds: one condition on the
// primary key, equal or by prefix. Everything matching returns in one page.
func (t *inMemoryTable) Query(_ context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	matches, err := queryMatcher(input)
	if err != nil {
		return nil, err
	}

	t.mtx.Lock()
	defer t.mtx.Unlock()

	keys := make([]dynamodbKey, 0, len(t.items))
	for key := range t.items {
		if matches(key.primaryKey) {
			keys = append(keys, key)
		}
	}
	// Ordered by sort key, the way DynamoDB returns a partition's items.
	slices.SortFunc(keys, func(a, b dynamodbKey) int {
		if primary := strings.Compare(a.primaryKey, b.primaryKey); primary != 0 {
			return primary
		}
		return strings.Compare(a.sortKey, b.sortKey)
	})

	items := make([]map[string]types.AttributeValue, 0, len(keys))
	for _, key := range keys {
		items = append(items, projectItem(t.items[key], input.AttributesToGet))
	}

	return &dynamodb.QueryOutput{
		Items:            items,
		Count:            int32(len(items)),
		ConsumedCapacity: consumedCapacity(),
	}, nil
}

// PutItem writes one item, rejecting it if a condition expression fails. The
// output is non-nil even alongside an error, because dynamodbKV.Put and Delete
// read ConsumedCapacity off it before testing the error.
func (t *inMemoryTable) PutItem(_ context.Context, input *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	key, err := itemKey(input.Item)
	if err != nil {
		return &dynamodb.PutItemOutput{}, err
	}

	t.mtx.Lock()
	defer t.mtx.Unlock()

	passed, err := t.conditionHolds(key, input.ConditionExpression, input.ExpressionAttributeValues)
	if err != nil {
		return &dynamodb.PutItemOutput{}, err
	}
	if !passed {
		return &dynamodb.PutItemOutput{}, &types.ConditionalCheckFailedException{
			Message: aws.String("The conditional request failed"),
		}
	}

	t.store(key, input.Item)
	return &dynamodb.PutItemOutput{ConsumedCapacity: consumedCapacity()}, nil
}

// DeleteItem removes one item. The output is non-nil alongside an error for the
// same reason as PutItem.
func (t *inMemoryTable) DeleteItem(_ context.Context, input *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	key, err := itemKey(input.Key)
	if err != nil {
		return &dynamodb.DeleteItemOutput{}, err
	}

	t.mtx.Lock()
	defer t.mtx.Unlock()

	passed, err := t.conditionHolds(key, input.ConditionExpression, input.ExpressionAttributeValues)
	if err != nil {
		return &dynamodb.DeleteItemOutput{}, err
	}
	if !passed {
		return &dynamodb.DeleteItemOutput{}, &types.ConditionalCheckFailedException{
			Message: aws.String("The conditional request failed"),
		}
	}

	delete(t.items, key)
	return &dynamodb.DeleteItemOutput{ConsumedCapacity: consumedCapacity()}, nil
}

// TransactWriteItems applies every item or none of them. A cancellation returns
// one reason per item, ConditionalCheckFailed for each item that failed and None
// for the rest.
func (t *inMemoryTable) TransactWriteItems(_ context.Context, input *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	t.mtx.Lock()
	defer t.mtx.Unlock()

	writes := make([]transactWrite, len(input.TransactItems))
	reasons := make([]types.CancellationReason, len(input.TransactItems))
	seen := make(map[dynamodbKey]struct{}, len(input.TransactItems))
	cancelled := false

	for i, item := range input.TransactItems {
		write, err := resolveTransactWrite(item)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[write.key]; duplicate {
			return nil, fmt.Errorf("in-memory dynamodb: a transaction cannot include multiple operations on one item, got two naming %s %s", write.key.primaryKey, write.key.sortKey)
		}
		seen[write.key] = struct{}{}

		passed, err := t.conditionHolds(write.key, write.condition, write.conditionValues)
		if err != nil {
			return nil, err
		}

		writes[i] = write
		reasons[i] = types.CancellationReason{Code: aws.String(cancellationReasonNone)}
		if !passed {
			reasons[i] = types.CancellationReason{Code: aws.String(cancellationReasonConditionalCheckFailed)}
			cancelled = true
		}
	}

	if cancelled {
		return nil, &types.TransactionCanceledException{
			Message:             aws.String("Transaction cancelled, please refer cancellation reasons for specific reasons"),
			CancellationReasons: reasons,
		}
	}

	for _, write := range writes {
		if write.item == nil {
			delete(t.items, write.key)
			continue
		}
		t.store(write.key, write.item)
	}

	return &dynamodb.TransactWriteItemsOutput{
		ConsumedCapacity: []types.ConsumedCapacity{*consumedCapacity()},
	}, nil
}

// transactWrite is one resolved item of a transaction. A nil item is a delete.
type transactWrite struct {
	key             dynamodbKey
	item            map[string]types.AttributeValue
	condition       *string
	conditionValues map[string]types.AttributeValue
}

// resolveTransactWrite returns the write a transaction item asks for, or an
// error for a kind dynamodb.go does not build.
func resolveTransactWrite(item types.TransactWriteItem) (transactWrite, error) {
	switch {
	case item.Put != nil:
		key, err := itemKey(item.Put.Item)
		if err != nil {
			return transactWrite{}, err
		}
		return transactWrite{
			key:             key,
			item:            item.Put.Item,
			condition:       item.Put.ConditionExpression,
			conditionValues: item.Put.ExpressionAttributeValues,
		}, nil

	case item.Delete != nil:
		key, err := itemKey(item.Delete.Key)
		if err != nil {
			return transactWrite{}, err
		}
		return transactWrite{
			key:             key,
			condition:       item.Delete.ConditionExpression,
			conditionValues: item.Delete.ExpressionAttributeValues,
		}, nil

	default:
		return transactWrite{}, fmt.Errorf("in-memory dynamodb: a transaction item must be a Put or a Delete")
	}
}

// conditionHolds reports whether the item at the key passes the condition
// expression, treating an unknown expression as an error rather than a pass.
//
// The caller holds the mutex.
func (t *inMemoryTable) conditionHolds(key dynamodbKey, expression *string, values map[string]types.AttributeValue) (bool, error) {
	if expression == nil {
		return true, nil
	}
	if *expression != versionedWriteCondition {
		return false, fmt.Errorf("in-memory dynamodb: unsupported condition expression %q", *expression)
	}

	want, ok := values[versionedWriteValue].(*types.AttributeValueMemberN)
	if !ok {
		return false, fmt.Errorf("in-memory dynamodb: condition expression %q needs a numeric %s", *expression, versionedWriteValue)
	}
	// Compared as integers, the way DynamoDB compares an N attribute.
	wantVersion, err := strconv.ParseInt(want.Value, 10, 64)
	if err != nil {
		return false, fmt.Errorf("in-memory dynamodb: condition %s %q is not an integer: %w", versionedWriteValue, want.Value, err)
	}

	stored, present := t.items[key][version]
	if !present {
		// The attribute_not_exists half of the expression: no stored version.
		return true, nil
	}
	have, ok := stored.(*types.AttributeValueMemberN)
	if !ok {
		return false, fmt.Errorf("in-memory dynamodb: stored %s is %T, not a number", version, stored)
	}
	haveVersion, err := strconv.ParseInt(have.Value, 10, 64)
	if err != nil {
		return false, fmt.Errorf("in-memory dynamodb: stored %s %q is not an integer: %w", version, have.Value, err)
	}
	return haveVersion == wantVersion, nil
}

// store keeps a copy of the attributes the caller passes in.
//
// The caller holds the mutex.
func (t *inMemoryTable) store(key dynamodbKey, item map[string]types.AttributeValue) {
	stored := make(map[string]types.AttributeValue, len(item))
	for name, value := range item {
		stored[name] = copyAttribute(value)
	}
	t.items[key] = stored
}

// queryMatcher returns a predicate on the primary key for the given query, or an
// error for a query dynamodb.go does not build.
func queryMatcher(input *dynamodb.QueryInput) (func(string) bool, error) {
	if err := unsupportedQueryField(input); err != nil {
		return nil, err
	}
	if input.KeyConditionExpression != nil {
		return nil, fmt.Errorf("in-memory dynamodb: unsupported KeyConditionExpression %q", *input.KeyConditionExpression)
	}
	if len(input.KeyConditions) != 1 {
		return nil, fmt.Errorf("in-memory dynamodb: expected one key condition, got %d", len(input.KeyConditions))
	}

	condition, ok := input.KeyConditions[primaryKey]
	if !ok {
		return nil, fmt.Errorf("in-memory dynamodb: expected a key condition on %s, got %s", primaryKey, strings.Join(slices.Sorted(maps.Keys(input.KeyConditions)), " "))
	}
	if len(condition.AttributeValueList) != 1 {
		return nil, fmt.Errorf("in-memory dynamodb: expected one key condition value, got %d", len(condition.AttributeValueList))
	}
	value, ok := condition.AttributeValueList[0].(*types.AttributeValueMemberS)
	if !ok {
		return nil, fmt.Errorf("in-memory dynamodb: key condition value is %T, not a string", condition.AttributeValueList[0])
	}

	switch condition.ComparisonOperator {
	case types.ComparisonOperatorEq:
		return func(key string) bool { return key == value.Value }, nil
	case types.ComparisonOperatorBeginsWith:
		return func(key string) bool { return strings.HasPrefix(key, value.Value) }, nil
	default:
		return nil, fmt.Errorf("in-memory dynamodb: unsupported comparison operator %s", condition.ComparisonOperator)
	}
}

// unsupportedQueryField fails a request field dynamodb.go never sets.
func unsupportedQueryField(input *dynamodb.QueryInput) error {
	for _, field := range []struct {
		name string
		set  bool
	}{
		{"ConditionalOperator", input.ConditionalOperator != ""},
		{"ConsistentRead", input.ConsistentRead != nil},
		{"ExclusiveStartKey", len(input.ExclusiveStartKey) > 0},
		{"ExpressionAttributeNames", len(input.ExpressionAttributeNames) > 0},
		{"ExpressionAttributeValues", len(input.ExpressionAttributeValues) > 0},
		{"FilterExpression", input.FilterExpression != nil},
		{"IndexName", input.IndexName != nil},
		{"Limit", input.Limit != nil},
		{"ProjectionExpression", input.ProjectionExpression != nil},
		{"QueryFilter", len(input.QueryFilter) > 0},
		{"ScanIndexForward", input.ScanIndexForward != nil},
		{"Select", input.Select != ""},
	} {
		if field.set {
			return fmt.Errorf("in-memory dynamodb: unsupported query field %s", field.name)
		}
	}
	return nil
}

// itemKey returns the table key the given attributes name. The sort key is
// absent from a key naming a whole ring.
func itemKey(item map[string]types.AttributeValue) (dynamodbKey, error) {
	primary, ok := item[primaryKey].(*types.AttributeValueMemberS)
	if !ok {
		return dynamodbKey{}, fmt.Errorf("in-memory dynamodb: item has no string %s", primaryKey)
	}

	key := dynamodbKey{primaryKey: primary.Value}
	if sort, ok := item[sortKey].(*types.AttributeValueMemberS); ok {
		key.sortKey = sort.Value
	}
	return key, nil
}

// projectItem returns the attributes the query asked for, or all of them when it
// asked for none.
func projectItem(item map[string]types.AttributeValue, attributes []string) map[string]types.AttributeValue {
	if len(attributes) == 0 {
		attributes = slices.Collect(maps.Keys(item))
	}

	out := make(map[string]types.AttributeValue, len(attributes))
	for _, name := range attributes {
		if value, ok := item[name]; ok {
			out[name] = copyAttribute(value)
		}
	}
	return out
}

// copyAttribute returns a value that shares nothing mutable with the one given.
func copyAttribute(value types.AttributeValue) types.AttributeValue {
	if binary, ok := value.(*types.AttributeValueMemberB); ok {
		return &types.AttributeValueMemberB{Value: append([]byte(nil), binary.Value...)}
	}
	return value
}

// consumedCapacity returns one capacity unit.
func consumedCapacity() *types.ConsumedCapacity {
	return &types.ConsumedCapacity{
		TableName:     aws.String(inMemoryTableName),
		CapacityUnits: aws.Float64(1),
	}
}
