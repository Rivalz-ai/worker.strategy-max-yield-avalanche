package influx

import (
	"fmt"
	"strings"
)

type QueryOptions struct {
	TimeRange   *[2]string
	BucketName  string
	Measurement string
	Where       map[string]string
	Tags        map[string][]string
	Fields      []string
	Window      string
	Last        bool
	Group       bool
	SortByTime  bool
	Limit       int64
	Offset      int64
	Count       string
}

func (qo *QueryOptions) String() (string, error) {
	if qo.TimeRange == nil {
		return "", fmt.Errorf("the TimeRange is required")
	}
	startTime := qo.TimeRange[0]
	endTime := qo.TimeRange[1]

	query := []string{}

	// from clause
	query = append(query, fmt.Sprintf(`from(bucket: "%s")`, qo.BucketName))

	// time range clause
	query = append(query, fmt.Sprintf(`range(start: %s, stop: %s)`, startTime, endTime))

	// measurement clause
	if qo.Measurement == "" {
		return "", fmt.Errorf("the Measurement is required")
	}
	query = append(query, fmt.Sprintf(`filter(fn: (r) => r["_measurement"] == "%s")`, qo.Measurement))

	// where clause
	where := []string{}
	if qo.Where != nil && len(qo.Where) > 0 {
		for key, val := range qo.Where {
			where = append(where, fmt.Sprintf(`r["%s"] == "%s"`, key, val))
		}
		query = append(query, fmt.Sprintf(`filter(fn: (r) => %s)`, strings.Join(where, " and ")))
	}

	// tag clause
	if qo.Tags != nil && len(qo.Tags) > 0 {
		for key, val := range qo.Tags {
			tags := []string{}
			for _, item := range val {
				tags = append(tags, fmt.Sprintf(`r["%s"] == "%s"`, key, item))
			}
			query = append(query, fmt.Sprintf(`filter(fn: (r) => %s)`, strings.Join(tags, " or ")))
		}
	}

	// select clause
	if qo.Fields != nil && len(qo.Fields) > 0 {
		selectClause := []string{}
		for _, field := range qo.Fields {
			selectClause = append(selectClause, fmt.Sprintf(`r["_field"] == "%s"`, field))
		}
		query = append(query, fmt.Sprintf(`filter(fn: (r) => %s)`, strings.Join(selectClause, " or ")))
	}

	// window clause
	if len(qo.Window) > 0 {
		query = append(query, fmt.Sprintf(`window(every: %s)`, qo.Window))
	}

	if qo.Last {
		query = append(query, `last()`)
	}
	// pivot clause
	query = append(query, `pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")`)

	if qo.Group {
		query = append(query, `group()`)
	}

	if qo.SortByTime {
		query = append(query, `sort(columns: ["_time"], desc: true)`)
	}

	if qo.Limit > 0 {
		if qo.Offset > 0 {
			query = append(query, fmt.Sprintf("`limit(n:%v, offset: %v)`", qo.Limit, qo.Offset))
		} else {
			query = append(query, fmt.Sprintf("`limit(n:%v)`", qo.Limit))
		}
	}

	if len(qo.Count) > 0 {
		query = append(query, fmt.Sprintf("`count(column: \"%v\")`", qo.Count))
	}

	return strings.Join(query, "\n|> "), nil
}
