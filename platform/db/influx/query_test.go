package influx

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestQueryOptions_String(t *testing.T) {
	opts := &QueryOptions{
		TimeRange:   &[2]string{"2022-09-27T00:00:00.000Z", "2022-09-27T23:00:00.000Z"},
		BucketName:  "iot_state",
		Measurement: "robot_state",
		Where: map[string]string{
			"deviceId": "71922044000721a",
		},
		Fields: []string{"rawData"},
	}

	str, err := opts.String()
	assert.NoError(t, err)
	t.Log(str)
}
