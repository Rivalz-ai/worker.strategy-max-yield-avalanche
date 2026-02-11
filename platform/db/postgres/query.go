package postgres
type QueryBuilder struct {
	Filter   	interface{} 	  `json:"filter,omitempty"`
	Limit       int64       `json:"limit,omitempty"`
	Offset      int64       `json:"offset,omitempty"`
	OrderBy     [][]string   `json:"order_by,omitempty"`
	Select      []string `json:"select,omitempty"`
}