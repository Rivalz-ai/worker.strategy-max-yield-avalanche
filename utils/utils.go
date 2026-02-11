package utils

import (
	"math/big"
	"strings"
	"sync"
	"time"
)

func Difference(a, b []int) []int {
	// Tạo map để tra nhanh phần tử trong b
	m := make(map[int]bool)
	for _, v := range b {
		m[v] = true
	}

	// Lọc phần tử trong a mà không có trong b
	var result []int
	for _, v := range a {
		if !m[v] {
			result = append(result, v)
		}
	}
	return result
}

var (
	RebalanceInterval sync.Map // key -> *time.Time
)

// Update cập nhật giá trị của key một cách thread-safe
func UpdateRebalanceInterval(key string, val *time.Time) {
	RebalanceInterval.Store(key, val)
}

// Get đọc giá trị (đọc an toàn)
func GetRebalanceInterval(key string) *time.Time {
	val, ok := RebalanceInterval.Load(key)
	if !ok {
		return nil
	}
	return val.(*time.Time)
}

// hàm cộng 2 số bigint dạng string trả về string
func AddBigIntString(a, b string) string {
	aBig, ok := new(big.Int).SetString(a, 10)
	if !ok {
		return ""
	}
	bBig, ok := new(big.Int).SetString(b, 10)
	if !ok {
		return ""
	}
	return aBig.Add(aBig, bBig).String()
}
func IsErrorSlippage(err_msg string) bool {
	//Price slippage
	//if err_msg contains "Price slippage"
	if strings.Contains(err_msg, "Price slippage check") {
		return true
	}
	return false
}
