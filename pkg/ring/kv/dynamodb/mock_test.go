package dynamodb

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// inMemoryTestKV returns the real dynamodbKV, which builds the conditions, over an in-memory table.
func inMemoryTestKV() (dynamodbKV, *inMemoryTable) {
	table := &inMemoryTable{items: map[dynamodbKey]map[string]types.AttributeValue{}}

	return dynamodbKV{
		ddbClient: table,
		logger:    TestLogger{},
		tableName: aws.String(inMemoryTableName),
	}, table
}

// storedAttribute returns one attribute of the item the table holds at the key.
func storedAttribute(t *testing.T, table *inMemoryTable, key dynamodbKey, name string) types.AttributeValue {
	t.Helper()

	table.mtx.Lock()
	defer table.mtx.Unlock()

	item, ok := table.items[key]
	require.Truef(t, ok, "the table holds no item at %+v", key)
	value, ok := item[name]
	require.Truef(t, ok, "the item at %+v has no %s", key, name)
	return value
}

// storedData returns the payload the table holds at the key.
func storedData(t *testing.T, table *inMemoryTable, key dynamodbKey) []byte {
	t.Helper()

	value, ok := storedAttribute(t, table, key, contentData).(*types.AttributeValueMemberB)
	require.Truef(t, ok, "%s is not binary", contentData)
	return value.Value
}

// storedVersion returns the version the table holds at the key.
func storedVersion(t *testing.T, table *inMemoryTable, key dynamodbKey) string {
	t.Helper()

	value, ok := storedAttribute(t, table, key, version).(*types.AttributeValueMemberN)
	require.Truef(t, ok, "%s is not a number", version)
	return value.Value
}

// tableHolds reports whether the table has an item at the key.
func tableHolds(table *inMemoryTable, key dynamodbKey) bool {
	table.mtx.Lock()
	defer table.mtx.Unlock()

	_, ok := table.items[key]
	return ok
}

// A write is rejected unless the row is still at the version its caller read.
func Test_InMemory_RejectsAStaleVersion(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()
	key := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}

	// An absent version is accepted, which is how a row is first created.
	_, retry, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{key: {data: []byte("first"), version: 0}}, nil)
	require.NoError(t, err)
	require.False(t, retry)
	require.Equal(t, []byte("first"), storedData(t, table, key))
	require.Equal(t, "1", storedVersion(t, table, key), "a write stores the version after its own")

	// A stale write is rejected, and reported as retryable so the CAS loop re-reads.
	_, retry, err = kv.Batch(ctx, map[dynamodbKey]dynamodbItem{key: {data: []byte("stale"), version: 0}}, nil)
	require.Error(t, err)
	require.True(t, retry)
	require.True(t, isConditionalCheckFailure(err))
	require.Equal(t, []byte("first"), storedData(t, table, key), "a rejected write must leave the row alone")
	require.Equal(t, "1", storedVersion(t, table, key))

	_, retry, err = kv.Batch(ctx, map[dynamodbKey]dynamodbItem{key: {data: []byte("second"), version: 1}}, nil)
	require.NoError(t, err)
	require.False(t, retry)
	require.Equal(t, []byte("second"), storedData(t, table, key))
	require.Equal(t, "2", storedVersion(t, table, key))
}

// A cancelled transaction writes none of its items.
func Test_InMemory_ACancelledTransactionWritesNothing(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()

	absent := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}
	held := dynamodbKey{primaryKey: "ring", sortKey: "p-1"}

	// p-1 goes to version 1, so the write claiming version 0 for it below is stale, while
	// p-0's would pass.
	_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{held: {data: []byte("held"), version: 0}}, nil)
	require.NoError(t, err)

	_, retry, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{
		absent: {data: []byte("created"), version: 0},
		held:   {data: []byte("overwritten"), version: 0},
	}, nil)
	require.Error(t, err)
	require.True(t, retry)

	// Which index failed depends on map iteration order, so compare the codes as a set.
	var cancelled *types.TransactionCanceledException
	require.ErrorAs(t, err, &cancelled)
	require.Len(t, cancelled.CancellationReasons, 2)

	codes := make([]string, 0, len(cancelled.CancellationReasons))
	for _, reason := range cancelled.CancellationReasons {
		require.NotNil(t, reason.Code)
		codes = append(codes, *reason.Code)
	}
	require.ElementsMatch(t, []string{cancellationReasonNone, cancellationReasonConditionalCheckFailed}, codes)

	require.False(t, tableHolds(table, absent), "the item whose condition held must not have been written")
	require.Equal(t, []byte("held"), storedData(t, table, held))
	require.Equal(t, "1", storedVersion(t, table, held))
}

// inMemoryTestQuery returns the query dynamodb.go builds for one ring key.
func inMemoryTestQuery(primary string, operator types.ComparisonOperator) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:              aws.String(inMemoryTableName),
		ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
		KeyConditions: map[string]types.Condition{
			primaryKey: {
				ComparisonOperator: operator,
				AttributeValueList: []types.AttributeValue{&types.AttributeValueMemberS{Value: primary}},
			},
		},
	}
}

// A request the fake does not recognise is an error rather than a match.
func Test_InMemory_RefusesAnUnrecognisedRequest(t *testing.T) {
	_, table := inMemoryTestKV()
	ctx := context.Background()

	// Query and List condition on the primary key alone.
	_, err := table.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(inMemoryTableName),
		KeyConditions: map[string]types.Condition{
			sortKey: {
				ComparisonOperator: types.ComparisonOperatorEq,
				AttributeValueList: []types.AttributeValue{&types.AttributeValueMemberS{Value: "p-0"}},
			},
		},
	})
	require.ErrorContains(t, err, primaryKey)

	// Any other condition expression is refused, not treated as unconditional.
	_, err = table.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(inMemoryTableName),
		Item:                generateItemKey(dynamodbKey{primaryKey: "ring", sortKey: "p-0"}),
		ConditionExpression: aws.String("attribute_not_exists(RingKey)"),
	})
	require.ErrorContains(t, err, "unsupported condition expression")

	// Only equality and prefix are implemented, which is all isPrefix varies.
	input := inMemoryTestQuery("ring", types.ComparisonOperatorGt)
	_, err = table.Query(ctx, input)
	require.ErrorContains(t, err, "unsupported comparison operator")

	// Key conditions are sent as KeyConditions, not as an expression.
	input = inMemoryTestQuery("ring", types.ComparisonOperatorEq)
	input.KeyConditionExpression = aws.String("RingKey = :k")
	_, err = table.Query(ctx, input)
	require.ErrorContains(t, err, "KeyConditionExpression")

	// A transaction carries a Put or a Delete; anything else is refused.
	_, err = table.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{{
			Update: &types.Update{
				TableName:        aws.String(inMemoryTableName),
				Key:              generateItemKey(dynamodbKey{primaryKey: "ring", sortKey: "p-0"}),
				UpdateExpression: aws.String("SET version = :v"),
			},
		}},
	})
	require.ErrorContains(t, err, "must be a Put or a Delete")

	t.Run("a query field the production code never sets", func(t *testing.T) {
		for _, tc := range []struct {
			field string
			set   func(*dynamodb.QueryInput)
		}{
			{"ConditionalOperator", func(q *dynamodb.QueryInput) { q.ConditionalOperator = types.ConditionalOperatorAnd }},
			{"ConsistentRead", func(q *dynamodb.QueryInput) { q.ConsistentRead = aws.Bool(true) }},
			{"ExclusiveStartKey", func(q *dynamodb.QueryInput) {
				q.ExclusiveStartKey = generateItemKey(dynamodbKey{primaryKey: "ring", sortKey: "p-0"})
			}},
			{"ExpressionAttributeNames", func(q *dynamodb.QueryInput) {
				q.ExpressionAttributeNames = map[string]string{"#key": primaryKey}
			}},
			{"ExpressionAttributeValues", func(q *dynamodb.QueryInput) {
				q.ExpressionAttributeValues = map[string]types.AttributeValue{versionedWriteValue: &types.AttributeValueMemberN{Value: "1"}}
			}},
			{"FilterExpression", func(q *dynamodb.QueryInput) { q.FilterExpression = aws.String("version > :v") }},
			{"IndexName", func(q *dynamodb.QueryInput) { q.IndexName = aws.String("an-index") }},
			{"Limit", func(q *dynamodb.QueryInput) { q.Limit = aws.Int32(1) }},
			{"ProjectionExpression", func(q *dynamodb.QueryInput) { q.ProjectionExpression = aws.String(contentData) }},
			{"QueryFilter", func(q *dynamodb.QueryInput) {
				q.QueryFilter = map[string]types.Condition{version: {ComparisonOperator: types.ComparisonOperatorEq}}
			}},
			{"ScanIndexForward", func(q *dynamodb.QueryInput) { q.ScanIndexForward = aws.Bool(false) }},
			{"Select", func(q *dynamodb.QueryInput) { q.Select = types.SelectCount }},
		} {
			t.Run(tc.field, func(t *testing.T) {
				input := inMemoryTestQuery("ring", types.ComparisonOperatorEq)
				_, err := table.Query(ctx, input)
				require.NoError(t, err, "the same query without the field has to be accepted")

				tc.set(input)
				_, err = table.Query(ctx, input)
				require.ErrorContains(t, err, tc.field)
			})
		}
	})
}

// A transaction naming one item twice is refused before anything is written.
func Test_InMemory_RefusesATransactionNamingOneItemTwice(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()
	key := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}

	// Both writes claim version 0, which the absent row satisfies, so each would pass on its own.
	put := func(data string) types.TransactWriteItem {
		return types.TransactWriteItem{Put: &types.Put{
			TableName:           aws.String(inMemoryTableName),
			Item:                kv.generatePutItemRequest(key, dynamodbItem{data: []byte(data)}),
			ConditionExpression: aws.String(versionedWriteCondition),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				versionedWriteValue: &types.AttributeValueMemberN{Value: "0"},
			},
		}}
	}

	_, err := table.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{put("first"), put("second")},
	})
	require.ErrorContains(t, err, "multiple operations on one item")
	require.False(t, tableHolds(table, key), "a refused transaction must write nothing")
}

// A prefix query and an equality query return different sets of ring keys.
func Test_InMemory_QueryFiltersByPrefixAndByEquality(t *testing.T) {
	kv, _ := inMemoryTestKV()
	ctx := context.Background()

	// One ring key is a prefix of the other, with distinct sort keys because Query
	// returns a map keyed by them.
	const (
		ringKey   = "partition-ring"
		shadowKey = "partition-ring-shadow"
	)
	own := dynamodbKey{primaryKey: ringKey, sortKey: "p-0"}
	shadow := dynamodbKey{primaryKey: shadowKey, sortKey: "p-1"}

	_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{
		own:    {data: []byte("own")},
		shadow: {data: []byte("shadow")},
	}, nil)
	require.NoError(t, err)

	prefixed, _, err := kv.Query(ctx, dynamodbKey{primaryKey: ringKey}, true)
	require.NoError(t, err)
	require.Equal(t, []string{"p-0", "p-1"}, slices.Sorted(maps.Keys(prefixed)), "a prefix query returns every ring key starting with it")

	exact, _, err := kv.Query(ctx, dynamodbKey{primaryKey: ringKey}, false)
	require.NoError(t, err)
	require.Equal(t, []string{"p-0"}, slices.Sorted(maps.Keys(exact)), "an equality query returns only its own ring key")
	require.Equal(t, []byte("own"), exact["p-0"].data)
}

// A single-item put and a single-item delete are both rejected on a stale version.
func Test_InMemory_RejectsAStaleSingleItemWrite(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()
	key := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}

	_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{key: {data: []byte("first"), version: 0}}, nil)
	require.NoError(t, err)
	require.Equal(t, "1", storedVersion(t, table, key))

	// The row is at version 1, so a write still claiming 0 is stale.
	stale := map[string]types.AttributeValue{
		versionedWriteValue: &types.AttributeValueMemberN{Value: "0"},
	}
	var failed *types.ConditionalCheckFailedException

	_, err = table.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                 aws.String(inMemoryTableName),
		Item:                      kv.generatePutItemRequest(key, dynamodbItem{data: []byte("stale"), version: 0}),
		ConditionExpression:       aws.String(versionedWriteCondition),
		ExpressionAttributeValues: stale,
	})
	require.ErrorAs(t, err, &failed)
	require.True(t, isConditionalCheckFailure(err), "the caller has to read this as retryable")
	require.Equal(t, []byte("first"), storedData(t, table, key), "a rejected put must leave the row alone")
	require.Equal(t, "1", storedVersion(t, table, key))

	_, err = table.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 aws.String(inMemoryTableName),
		Key:                       generateItemKey(key),
		ConditionExpression:       aws.String(versionedWriteCondition),
		ExpressionAttributeValues: stale,
	})
	require.ErrorAs(t, err, &failed)
	require.True(t, isConditionalCheckFailure(err), "the caller has to read this as retryable")
	require.True(t, tableHolds(table, key), "a rejected delete must leave the row")
	require.Equal(t, []byte("first"), storedData(t, table, key))
	require.Equal(t, "1", storedVersion(t, table, key))
}

// Versions are compared as numbers, so "01" and "1" are one version.
func Test_InMemory_ComparesVersionsAsNumbers(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()
	key := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}

	_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{key: {data: []byte("first"), version: 0}}, nil)
	require.NoError(t, err)
	require.Equal(t, "1", storedVersion(t, table, key))

	// A non-canonical spelling of the version the row holds is the same version.
	_, err = table.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(inMemoryTableName),
		Item:                kv.generatePutItemRequest(key, dynamodbItem{data: []byte("second"), version: 1}),
		ConditionExpression: aws.String(versionedWriteCondition),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			versionedWriteValue: &types.AttributeValueMemberN{Value: "01"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []byte("second"), storedData(t, table, key))

	// A value that is not an integer is an error, not a mismatch.
	_, err = table.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String(inMemoryTableName),
		Item:                kv.generatePutItemRequest(key, dynamodbItem{data: []byte("third"), version: 2}),
		ConditionExpression: aws.String(versionedWriteCondition),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			versionedWriteValue: &types.AttributeValueMemberN{Value: "2.0"},
		},
	})
	require.ErrorContains(t, err, "is not an integer")
	require.False(t, isConditionalCheckFailure(err), "a malformed version must not read as a retryable conflict")
	require.Equal(t, []byte("second"), storedData(t, table, key))
}

// The table copies what it stores and what it returns, so nothing aliases a row.
func Test_InMemory_CopiesWhatItStoresAndReturns(t *testing.T) {
	_, table := inMemoryTestKV()
	ctx := context.Background()
	key := dynamodbKey{primaryKey: "ring", sortKey: "p-0"}

	const shadowAttribute = "Shadow"
	data := []byte("stored")
	item := generateItemKey(key)
	item[contentData] = &types.AttributeValueMemberB{Value: data}

	_, err := table.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(inMemoryTableName),
		Item:      item,
	})
	require.NoError(t, err)

	// The caller still holds the map it passed and the slice inside it.
	item[contentData] = &types.AttributeValueMemberB{Value: []byte("replaced")}
	item[shadowAttribute] = &types.AttributeValueMemberS{Value: "added after the put"}
	data[0] = 'X'

	require.Equal(t, []byte("stored"), storedData(t, table, key), "the row must not follow the caller's bytes")
	table.mtx.Lock()
	_, leaked := table.items[key][shadowAttribute]
	table.mtx.Unlock()
	require.False(t, leaked, "an attribute added after the put must not appear in the row")

	first, err := table.Query(ctx, inMemoryTestQuery("ring", types.ComparisonOperatorEq))
	require.NoError(t, err)
	require.Len(t, first.Items, 1)
	returned, ok := first.Items[0][contentData].(*types.AttributeValueMemberB)
	require.Truef(t, ok, "%s is not binary", contentData)
	returned.Value[0] = 'Y'

	second, err := table.Query(ctx, inMemoryTestQuery("ring", types.ComparisonOperatorEq))
	require.NoError(t, err)
	require.Len(t, second.Items, 1)
	again, ok := second.Items[0][contentData].(*types.AttributeValueMemberB)
	require.Truef(t, ok, "%s is not binary", contentData)
	require.Equal(t, []byte("stored"), again.Value, "a second read must not see an edit made to the first result")
}

// Query returns the attributes the request asked for, or all of them for none.
func Test_InMemory_QueryProjectsTheAttributesAskedFor(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()

	_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{
		{primaryKey: "ring", sortKey: "p-0"}: {data: []byte("stored")},
	}, nil)
	require.NoError(t, err)

	input := inMemoryTestQuery("ring", types.ComparisonOperatorEq)
	input.AttributesToGet = []string{sortKey}
	projected, err := table.Query(ctx, input)
	require.NoError(t, err)
	require.Len(t, projected.Items, 1)
	require.Equal(t, []string{sortKey}, slices.Sorted(maps.Keys(projected.Items[0])))

	all, err := table.Query(ctx, inMemoryTestQuery("ring", types.ComparisonOperatorEq))
	require.NoError(t, err)
	require.Len(t, all.Items, 1)
	require.ElementsMatch(t, []string{primaryKey, sortKey, contentData, version}, slices.Collect(maps.Keys(all.Items[0])))
}

// Query returns a ring's items in sort-key order.
func Test_InMemory_QueryReturnsItemsInSortKeyOrder(t *testing.T) {
	kv, table := inMemoryTestKV()
	ctx := context.Background()

	// Written descending, and enough that randomised map iteration cannot land on ascending order.
	want := []string{"p-0", "p-1", "p-2", "p-3", "p-4", "p-5"}
	for _, id := range slices.Backward(want) {
		_, _, err := kv.Batch(ctx, map[dynamodbKey]dynamodbItem{
			{primaryKey: "ring", sortKey: id}: {data: []byte(id)},
		}, nil)
		require.NoError(t, err)
	}

	out, err := table.Query(ctx, inMemoryTestQuery("ring", types.ComparisonOperatorEq))
	require.NoError(t, err)

	got := make([]string, 0, len(out.Items))
	for _, item := range out.Items {
		value, ok := item[sortKey].(*types.AttributeValueMemberS)
		require.Truef(t, ok, "%s is not a string", sortKey)
		got = append(got, value.Value)
	}
	require.Equal(t, want, got)
}
