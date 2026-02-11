package amm

import (
	"math"

	"gonum.org/v1/gonum/mat"
)

var Epsilon = math.Nextafter(1.0, 2.0) - 1.0

func getEPS() float64 {
	return math.Pow(3*Epsilon, 1.0/3)
}

func (a *Amm) GetJacobian(poolReserves []float64, poolInvariant float64, refIndex, monitorIndex int, form string, getConsFunc Conservation) *mat.Dense {
	n := len(poolReserves)
	jac := mat.NewDense(n+1, n, nil)
	for i := 0; i < n; i++ {
		var mtrCol []float64
		for j := 0; j < n; j++ {
			drtPrice := a.DerivativePriceFunc(poolReserves, poolInvariant, refIndex, i, j, getConsFunc)
			mtrCol = append(mtrCol, drtPrice)
		}
		jac.SetRow(i, mtrCol)
	}

	for i := 0; i < n; i++ {
		v := a.FirstDerivativeF(poolReserves, poolInvariant, i, getConsFunc)
		jac.Set(n, i, v)
	}

	if form == "reduced" {
		var delCols []int
		var delRows []int
		for i := 0; i < n; i++ {
			if i != refIndex && i != monitorIndex {
				delCols = append(delCols, i)
			}
		}

		for i := 0; i < n; i++ {
			if i != monitorIndex && i != n {
				delRows = append(delRows, i)
			}
		}

		return DeleteRowColums(jac, delCols, delRows)
	}

	return nil
}

func (a *Amm) DerivativePriceFunc(poolReserves []float64, poolInvariant float64, refIndex, indexi, indexj int, getConsFunc Conservation) float64 {
	dFij := a.SecondDerivativeF(poolReserves, poolInvariant, indexi, indexj, getConsFunc)
	dFrefj := a.SecondDerivativeF(poolReserves, poolInvariant, refIndex, indexj, getConsFunc)
	dFref := a.FirstDerivativeF(poolReserves, poolInvariant, refIndex, getConsFunc)
	dFi := a.FirstDerivativeF(poolReserves, poolInvariant, indexi, getConsFunc)

	result := (dFij*dFref - dFrefj*dFi) / (math.Pow(dFref, 2))
	return result
}

func (a *Amm) FirstDerivativeF(poolReserves []float64, poolInvariant float64, refIndex int, getConsFunc Conservation) float64 {
	// cal dF / dx_i
	eps := getEPS()
	dt := eps * poolReserves[refIndex]
	deltaR := make([]float64, len(poolReserves))
	deltaR[refIndex] = dt

	consFuncPlus := getConsFunc(poolReserves, poolInvariant, deltaR)
	deltaR[refIndex] = -dt
	consFuncMinus := getConsFunc(poolReserves, poolInvariant, deltaR)

	dF := (consFuncPlus - consFuncMinus) / (2 * dt)
	return dF
}

func (a *Amm) SecondDerivativeF(poolReserves []float64, poolInvariant float64, index1, index2 int, getConsFunc Conservation) float64 {
	eps := getEPS()
	dt1 := eps * poolReserves[index1]
	dt2 := eps * poolReserves[index2]
	if index1 != index2 {
		deltaPlus1Plus2 := make([]float64, len(poolReserves))
		deltaPlus1Plus2[index1] = dt1
		deltaPlus1Plus2[index2] = dt2

		deltaPlus1Minus2 := make([]float64, len(poolReserves))
		deltaPlus1Minus2[index1] = dt1
		deltaPlus1Minus2[index2] = -dt2

		consFuncPlusPlus := getConsFunc(poolReserves, poolInvariant, deltaPlus1Plus2)
		consFuncPlusMinus := getConsFunc(poolReserves, poolInvariant, deltaPlus1Minus2)

		deltaPlus1Plus2[index1] = -dt1
		deltaPlus1Plus2[index2] = -dt2
		consFuncMinusMinus := getConsFunc(poolReserves, poolInvariant, deltaPlus1Plus2)

		deltaPlus1Minus2[index1] = -dt1
		deltaPlus1Minus2[index2] = dt2
		consFuncMinusPlus := getConsFunc(poolReserves, poolInvariant, deltaPlus1Minus2)

		dF := ((consFuncPlusPlus - consFuncPlusMinus) - (consFuncMinusPlus - consFuncMinusMinus)) / (4 * dt1 * dt2)
		return dF
	}

	delta := make([]float64, len(poolReserves))
	delta[index1] = dt1
	poolPlus := PlusSlice(poolReserves, delta)
	poolMinus := MinusSlice(poolReserves, delta)
	dF := (a.FirstDerivativeF(poolPlus, poolInvariant, index1, getConsFunc) - a.FirstDerivativeF(poolMinus, poolInvariant, index1, getConsFunc)) / (2 * dt1)

	return dF
}

func PlusSlice(a []float64, b []float64) []float64 {
	var result []float64
	for i, value := range a {
		if len(b) > i {
			result = append(result, value+b[i])
			continue
		}
		result = append(result, value)
	}

	return result
}

func MinusSlice(a []float64, b []float64) []float64 {
	var result []float64
	for i, value := range a {
		if len(b) > i {
			result = append(result, value-b[i])
			continue
		}
		result = append(result, value)
	}

	return result
}

func MulSlice(a []float64, b []float64) []float64 {
	var result []float64
	for i, value := range a {
		if len(b) > i {
			result = append(result, value*b[i])
			continue
		}
		result = append(result, value)
	}

	return result
}
