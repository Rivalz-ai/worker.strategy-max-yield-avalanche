package amm

import (
	"errors"
	"fmt"

	"gonum.org/v1/gonum/mat"
)

func unflatten(r, c int, d []float64) [][]float64 {
	m := make([][]float64, r)
	for i := 0; i < r; i++ {
		m[i] = d[i*c : (i+1)*c]
	}
	return m
}

func removeColumn(matrix [][]float64, cols []int) [][]float64 {
	result := make([][]float64, len(matrix))
	if len(cols) == 0 {
		return matrix
	}

	for i, row := range matrix {
		for _, col := range cols {
			result[i] = append(row[:col], row[col+1:]...)
		}
	}

	return result
}

func removeRows(matrix [][]float64, rows []int) [][]float64 {
	var values [][]float64
	for _, row := range rows {
		values = append(matrix[:row], matrix[row+1:]...)
	}

	return values
}

func DeleteRowColums(jac *mat.Dense, cols []int, rows []int) *mat.Dense {
	numCols := jac.RawMatrix().Cols - len(cols)
	numRows := jac.RawMatrix().Rows - len(rows)
	jA := mat.NewDense(numRows, numCols, nil)
	values := unflatten(jac.RawMatrix().Rows, jac.RawMatrix().Cols, jac.RawMatrix().Data)
	modifiedMatrix := removeRows(values, rows)
	modifiedMatrix = removeColumn(modifiedMatrix, cols)

	for i, row := range modifiedMatrix {
		jA.SetRow(i, row)
	}

	return jA
}

func InverseMatrix(jac *mat.Dense) (*mat.Dense, error) {
	var temp mat.Dense
	matrixI := Eye(2, 1e-20)
	temp.Add(jac, matrixI)
	var jacInv mat.Dense
	err := jacInv.Inverse(&temp)
	if err != nil {
		if _, ok := err.(mat.Condition); !ok {
			return nil, errors.New(fmt.Sprintf("error while processing: %T - %s\n", err, err.Error()))
		}
	}

	return &jacInv, nil
}

func Eye(n int, number float64) *mat.Dense {
	d := make([]float64, n*n)
	for i := 0; i < n*n; i += n + 1 {
		d[i] = 1 * number
	}
	return mat.NewDense(n, n, d)
}

func MulWithNumber(jac *mat.Dense, number float64) *mat.Dense {
	r, c := jac.Dims()
	d := make([]float64, r*c)
	data := jac.RawMatrix().Data
	for i, ans := range data {
		d[i] = ans * number
	}

	return mat.NewDense(r, c, d)
}
