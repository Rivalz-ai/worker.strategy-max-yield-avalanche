package mongo

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func (m *Collection) Watch(ctx context.Context, pipeline interface{}, options ...*options.ChangeStreamOptions) (*mongo.ChangeStream, *status.DBResponse) {
	colErr := m.checkCollection()
	if colErr != nil {
		return nil, colErr
	}

	changeStream, err := m.col.Watch(ctx, pipeline, options...)
	if err != nil {
		return nil, &status.DBResponse{
			Status:  status.DBStatus.Error,
			Message: "DB Error: " + err.Error(),
		}
	}

	return changeStream, &status.DBResponse{
		Status:  status.DBStatus.Ok,
		Message: "Watch " + m.ColName + " successfully",
	}
}
