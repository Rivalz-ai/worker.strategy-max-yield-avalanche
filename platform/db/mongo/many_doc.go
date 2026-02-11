package mongo

import (
	"context"
	"reflect"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/enum"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	//"fmt"
)

func (m *Collection) Aggregate(pipeline interface{}, result interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	cursor, err := m.col.Aggregate(context.TODO(), pipeline)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Aggregate - " + err.Error(),
			ErrorCode: enum.AGGREGATE_FAILED,
		}
	}

	err = cursor.All(context.TODO(), result)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Aggregate - " + err.Error(),
			ErrorCode: enum.AGGREGATE_FAILED,
		}
	}

	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Aggregate documents successfully",
	}
}

func (m *Collection) AggregateWithCtx(ctx context.Context, pipeline interface{}, result interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	if ctx == nil {
		ctx = context.TODO()
	}

	cursor, err := m.col.Aggregate(ctx, pipeline)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Aggregate - " + err.Error(),
			ErrorCode: enum.AGGREGATE_FAILED,
		}
	}

	err = cursor.All(ctx, result)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Aggregate - " + err.Error(),
			ErrorCode: enum.AGGREGATE_FAILED,
		}
	}

	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Aggregate documents successfully",
	}
}

func (m *Collection) Distinct(filter interface{}, field string, opt ...*options.DistinctOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	// convert query to bson
	bFilter, err := m.convertToBson(filter)
	if err != nil {
		return m.parseConversionError(err, "Distinct")
	}

	result, err := m.col.Distinct(context.TODO(), field, bFilter, opt...)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Distinct " + err.Error(),
			ErrorCode: enum.DISTINCT_FAILED,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Data:    result,
		Message: "Distinct documents successfully",
		Total:   int64(len(result)),
	}
}

func (m *Collection) Count(ctx context.Context, query interface{}, opts ...*options.CountOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	// convert query to bson
	bFilter, err := m.convertToBson(query)
	if err != nil {
		return m.parseConversionError(err, "Count")
	}

	if ctx == nil {
		context.TODO()
	}
	total, err := m.col.CountDocuments(ctx, bFilter, opts...)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "Count error: " + err.Error(),
			ErrorCode: enum.COUNT_FAILED,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Count documents successfully",
		Total:   total,
	}
}

func (m *Collection) mergeFindOptions(opts ...*options.FindOptions) *options.FindOptions {
	findOptions := &options.FindOptions{}
	for _, co := range opts {
		if co == nil {
			continue
		}
		if co.Collation != nil {
			findOptions.Collation = co.Collation
		}
		if co.Comment != nil {
			findOptions.Comment = co.Comment
		}
		if co.Hint != nil {
			findOptions.Hint = co.Hint
		}
		if co.MaxTime != nil {
			findOptions.MaxTime = co.MaxTime
		}
		if co.Projection != nil {
			findOptions.Projection = co.Projection
		}
	}

	return findOptions
}

// can be used to check for other fields too
func IsSortFieldsNil(sortFields interface{}) bool {
	if sortFields == nil {
		return true
	}

	return reflect.ValueOf(sortFields).IsNil()
}

// sortFields *bson.M or *bson.D
func (m *Collection) QueryMany(ctx context.Context, query interface{}, offset int64, limit int64, sortFields interface{}, opts ...*options.FindOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	opt := m.mergeFindOptions(opts...)

	k := int64(5000)
	if limit <= 0 {
		opt.Limit = &k
	} else {
		opt.Limit = &limit
	}
	if offset > 0 {
		opt.Skip = &offset
	}
	if !IsSortFieldsNil(sortFields) {
		opt.Sort = sortFields
	}

	// convert to bson
	bFilter, err := m.convertToBson(query)
	//fmt.Printf("convertToBson Filter: %+v\r\n",bFilter)
	if err != nil {
		return m.parseConversionError(err, "QueryMany")
	}

	// find
	if ctx == nil {
		ctx = context.TODO()
	}
	result, e := m.col.Find(ctx, bFilter, opt)
	if e != nil {
		return m.parseError(e, "QueryMany", enum.QUERY_FAILED)
	}
	if e := result.Err(); e != nil {
		return m.parseError(e, "QueryMany", enum.QUERY_FAILED)
	}

	// !!! don't use the given context in this step
	// convert output to object
	list := m.newList(int(limit))
	//fmt.Printf("len List: %+v\r\n",list)
	//fmt.Printf("Before List: %+v\r\n",list)
	err = result.All(context.TODO(), &list)
	result.Close(context.TODO())
	//fmt.Printf("After List: %+v\r\n",list)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: " + err.Error(),
			ErrorCode: enum.QUERY_FAILED,
		}
	}
	count := reflect.ValueOf(list).Len()
	//fmt.Printf("Count: %+v\r\n",count)
	if count == 0 {
		return &status.DBResponse{
			Status:    status.DBStatus.NotFound,
			Message:   "Not found any matched " + m.ColName,
			ErrorCode: enum.NO_DOCUMENT_FOUND,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Query " + m.ColName + " successfully",
		Data:    list,
		Total:   int64(count),
	}
}

func (m *Collection) QueryManySelector(ctx context.Context, query interface{}, offset int64, limit int64, sortFields interface{}, projection interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	opt := &options.FindOptions{}
	k := int64(5000)
	if limit <= 0 {
		opt.Limit = &k
	} else {
		opt.Limit = &limit
	}
	if offset > 0 {
		opt.Skip = &offset
	}
	if !IsSortFieldsNil(sortFields) {
		opt.Sort = sortFields
	}
	if !IsSortFieldsNil(projection) {
		opt.Projection = projection
	}
	// convert to bson
	bFilter, err := m.convertToBson(query)
	//fmt.Printf("convertToBson Filter: %+v\r\n",bFilter)
	if err != nil {
		return m.parseConversionError(err, "QueryManySelector")
	}

	// find
	if ctx == nil {
		ctx = context.TODO()
	}
	result, e := m.col.Find(ctx, bFilter, opt)
	if e != nil {
		return m.parseError(e, "QueryManySelector", enum.QUERY_FAILED)
	}
	if e := result.Err(); e != nil {
		return m.parseError(e, "QueryManySelector", enum.QUERY_FAILED)
	}

	// !!! don't use the given context in this step
	// convert output to object
	list := m.newList(int(limit))
	//fmt.Printf("len List: %+v\r\n",list)
	//fmt.Printf("Before List: %+v\r\n",list)
	err = result.All(context.TODO(), &list)
	result.Close(context.TODO())
	//fmt.Printf("After List: %+v\r\n",list)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: " + err.Error(),
			ErrorCode: enum.QUERY_FAILED,
		}
	}
	count := reflect.ValueOf(list).Len()
	//fmt.Printf("Count: %+v\r\n",count)
	if count == 0 {
		return &status.DBResponse{
			Status:    status.DBStatus.NotFound,
			Message:   "Not found any matched " + m.ColName,
			ErrorCode: enum.NO_DOCUMENT_FOUND,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Query " + m.ColName + " successfully",
		Data:    list,
		Total:   int64(count),
	}
}

func (m *Collection) mergeUpdateOptions(opts ...*options.UpdateOptions) *options.UpdateOptions {
	updateOptions := &options.UpdateOptions{}
	for _, co := range opts {
		if co == nil {
			continue
		}

		if co.Collation != nil {
			updateOptions.Collation = co.Collation
		}
		if co.Comment != nil {
			updateOptions.Comment = co.Comment
		}

		if co.Hint != nil {
			updateOptions.Hint = co.Hint
		}

		if co.ArrayFilters != nil {
			updateOptions.ArrayFilters = co.ArrayFilters
		}

		if co.BypassDocumentValidation != nil {
			updateOptions.BypassDocumentValidation = co.BypassDocumentValidation
		}

		if co.Upsert != nil {
			updateOptions.Upsert = co.Upsert
		}
	}

	return updateOptions
}

func (m *Collection) UpdateMany(ctx context.Context, query interface{}, updater interface{}, opts ...*options.UpdateOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	// convert updater to bson
	bUpdater, err1 := m.convertToBson(updater)
	if err1 != nil {
		return m.parseConversionError(err1, "UpdateMany")
	}
	bUpdater[enum.UPDATED_TIME] = time.Now()

	// convert query to bson
	bFilter, err2 := m.convertToBson(query)
	if err2 != nil {
		return m.parseConversionError(err2, "UpdateMany")
	}

	// update
	if ctx == nil {
		ctx = context.TODO()
	}

	opt := m.mergeUpdateOptions(opts...)
	result, e := m.col.UpdateMany(ctx, bFilter, bson.M{"$set": bUpdater}, opt)
	if e != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Update - " + e.Error(),
			ErrorCode: enum.UPDATE_FAILED,
		}
	}

	if result.MatchedCount == 0 {
		return &status.DBResponse{
			Status:    status.DBStatus.NotFound,
			Message:   "Not found any matched " + m.ColName,
			ErrorCode: enum.NO_DOCUMENT_FOUND,
		}
	}

	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Update " + m.ColName + " successfully",
		Total:   result.ModifiedCount,
	}
}

func (m *Collection) CreateMany(ctx context.Context, entityList interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	list, err := m.interfaceSlice(entityList)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Create many - Invalid input data",
			ErrorCode: enum.INVALID_SLICE,
		}
	}

	// convert to bson
	var bsonList []interface{}
	now := time.Now()
	for _, item := range list {
		obj, e := m.convertToBson(item)
		if e != nil {
			return m.parseConversionError(e, "CreateMany")

		}
		if obj[enum.CREATED_TIME] == nil {
			obj[enum.CREATED_TIME] = now
		}
		if obj[enum.UPDATED_TIME] == nil {
			obj[enum.UPDATED_TIME] = obj[enum.CREATED_TIME]
		}
		bsonList = append(bsonList, obj)
	}

	// insert
	if ctx == nil {
		ctx = context.TODO()
	}
	result, err := m.col.InsertMany(ctx, bsonList)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB Error: " + err.Error(),
			ErrorCode: enum.CREATE_FAILED,
		}
	}

	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Create " + m.ColName + " successfully",
		Data:    result.InsertedIDs,
	}
}

func (m *Collection) DeleteMany(ctx context.Context, query interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	// convert query to bson
	bFilter, err := m.convertToBson(query)
	if err != nil {
		return m.parseConversionError(err, "DeleteMany")
	}

	if ctx == nil {
		ctx = context.TODO()
	}
	result, err := m.col.DeleteMany(ctx, bFilter)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "Delete error: " + err.Error(),
			ErrorCode: enum.DELETE_FAILED,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Delete " + m.ColName + " successfully",
		Total:   result.DeletedCount,
	}
}

func (m *Collection) BulkWrite(ctx context.Context, models []mongo.WriteModel, arg ...*options.BulkWriteOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	resp, err := m.col.BulkWrite(ctx, models, arg...)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "Write bulk error: " + err.Error(),
			ErrorCode: enum.WRITE_BULK_FAILED,
		}
	}
	if resp.MatchedCount > 0 || resp.DeletedCount > 0 || resp.InsertedCount > 0 || resp.ModifiedCount > 0 || resp.UpsertedCount > 0 {
		dbResp := &status.DBResponse{
			Status:  status.DBStatus.Ok,
			Message: "Write bulk success",
		}
		if len(resp.UpsertedIDs) > 0 {
			dbResp.Data = []map[int64]interface{}{resp.UpsertedIDs}
		}
		return dbResp
	}

	return nil
}

func (m *Collection) Explain(ctx context.Context, query interface{}) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	findCmd := bson.D{{Key: "find", Value: m.ColName}, {Key: "filter", Value: query}}
	command := bson.D{{Key: "explain", Value: findCmd}, {Key: "verbosity", Value: "queryPlanner"}}
	opts := options.RunCmd().SetReadPreference(readpref.Primary())
	var result bson.M
	err := m.db.RunCommand(context.TODO(), command, opts).Decode(&result)
	if err != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "Explain error: " + err.Error(),
			ErrorCode: enum.EXPLAIN_FAILED,
		}
	}
	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Explain " + m.ColName + " successfully",
		Data:    result,
	}
}
func GetType(obj interface{}) string {
	// t := reflect.TypeOf(obj)
	// return t.Name()
	if t := reflect.TypeOf(obj); t.Kind() == reflect.Ptr {
		return t.Elem().Name()
	} else {
		return t.Name()
	}
}

// UpdateManyR R = Raw find multiple documents and update
func (m *Collection) UpdateManyR(ctx context.Context, query interface{}, updater interface{}, opts ...*options.UpdateOptions) *status.DBResponse {
	colErr := m.checkCollection()
	if colErr != nil {
		return colErr
	}

	// convert updater to bson
	bUpdater, err1 := m.convertToBson(updater)
	if err1 != nil {
		return m.parseConversionError(err1, "UpdateMany")
	}
	update := bson.M{
		enum.UPDATED_TIME: time.Now(),
	}
	if u, ok := bUpdater["$set"]; ok {
		um, err := m.convertToBson(u)
		if err != nil {
			return m.parseConversionError(err, "UpdateMany")
		}
		um[enum.UPDATED_TIME] = time.Now()
		update = um
	}

	createdTime, ok := update[enum.CREATED_TIME]
	if !ok || createdTime == nil {
		createdTime = update[enum.UPDATED_TIME]
	}
	bUpdater["$set"] = update
	bUpdater["$setOnInsert"] = bson.M{
		enum.CREATED_TIME: createdTime,
	}

	// convert query to bson
	bFilter, err2 := m.convertToBson(query)
	if err2 != nil {
		return m.parseConversionError(err2, "UpdateMany")
	}

	// update
	if ctx == nil {
		ctx = context.TODO()
	}

	opt := m.mergeUpdateOptions(opts...)
	result, e := m.col.UpdateMany(ctx, bFilter, bUpdater, opt)
	if e != nil {
		return &status.DBResponse{
			Status:    status.DBStatus.Error,
			Message:   "DB error: Update - " + e.Error(),
			ErrorCode: enum.UPDATE_FAILED,
		}
	}

	if result.MatchedCount == 0 {
		return &status.DBResponse{
			Status:    status.DBStatus.NotFound,
			Message:   "Not found any matched " + m.ColName,
			ErrorCode: enum.NO_DOCUMENT_FOUND,
		}
	}

	return &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Update " + m.ColName + " successfully",
		Total:   result.ModifiedCount,
	}
}
