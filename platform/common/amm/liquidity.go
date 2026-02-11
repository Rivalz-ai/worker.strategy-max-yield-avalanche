package amm

import (
	"fmt"
	"math"

	"gonum.org/v1/gonum/mat"
)

func (a *Amm) CalDeltaReserves(poolReserves []float64, poolInvariant float64, refIndex, monitorIndex int, alpha, priceDepth float64, getConsFunc Conservation) ([]float64, []float64) {
	spotPrices := a.GetSpotPrice(poolReserves, poolInvariant, refIndex, getConsFunc)
	priceCurrent := spotPrices[monitorIndex]
	targetPriceP := priceCurrent * (1 + priceDepth)
	targetPriceM := priceCurrent * (1 - priceDepth)

	poolReservesP := a.GetPoolReservesFromPrice(poolReserves, spotPrices, poolInvariant, targetPriceP, refIndex, monitorIndex, alpha, getConsFunc)
	poolReservesM := a.GetPoolReservesFromPrice(poolReserves, spotPrices, poolInvariant, targetPriceM, refIndex, monitorIndex, alpha, getConsFunc)
	deltaP := MinusSlice(poolReservesP, poolReserves)
	deltaM := MinusSlice(poolReservesM, poolReserves)
	return deltaP, deltaM
}

func (a *Amm) GetPoolReservesFromPrice(poolReserves, spotPrices []float64, poolInvariant, targetPrice float64, refIndex, monitorIndex int, alpha float64, getConsFunc Conservation) []float64 {
	fullRvec := a.GuesstimateInitReserves(poolReserves, spotPrices, poolInvariant, targetPrice, refIndex, monitorIndex, getConsFunc)
	newPoolReserves := a.LinearRegression(fullRvec, poolInvariant, targetPrice, refIndex, monitorIndex, alpha, getConsFunc)
	return newPoolReserves
}

func (a *Amm) GetSpotPrice(poolReserves []float64, poolInvariant float64, refIndex int, getConsFunc Conservation) []float64 {
	var prices []float64
	consFuncRef := a.FirstDerivativeF(poolReserves, poolInvariant, refIndex, getConsFunc)
	for i := 0; i < len(poolReserves); i++ {
		consFunci := a.FirstDerivativeF(poolReserves, poolInvariant, i, getConsFunc)
		prices = append(prices, consFunci/consFuncRef)
	}
	return prices
}

func (a *Amm) GuesstimateInitReserves(poolReserves, spotPrices []float64, poolInvariant, targetPrice float64, refIndex, monitorIndex int, getConsFunc Conservation) []float64 {
	indexIn := refIndex
	indexOut := monitorIndex
	currentSpotPrice := spotPrices[monitorIndex]
	_poolReserves := make([]float64, len(poolReserves))

	moving := targetPrice - currentSpotPrice
	// MovingLeft
	if moving < 0 {
		indexIn = monitorIndex
		indexOut = refIndex
	}

	// giả lập swap de thay doi gia và tìm ra giá gần với targetPrice
	// giả lập bỏ 1 lượng amounIn reserve cua indexIn vào pool
	step := 100
	var amountIns []float64
	for i := 1; i < 1000*step; i++ {
		val := poolReserves[indexIn] / float64(step*i)
		amountIns = append(amountIns, val)
	}

	for _, amount := range amountIns {
		amountOut := a.getAmountOut(poolReserves, poolInvariant, amount, indexIn, indexOut, getConsFunc)
		copy(_poolReserves, poolReserves)
		_poolReserves[indexIn] += amount
		_poolReserves[indexOut] -= amountOut
		price := a.GetSpotPrice(_poolReserves, poolInvariant, refIndex, getConsFunc)
		if moving < 0 && price[monitorIndex] <= targetPrice {
			break
		}

		if moving > 0 && price[monitorIndex] >= targetPrice {
			break
		}
	}

	return _poolReserves
}

func (a *Amm) LinearRegression(poolReserves []float64, poolInvariant, targetPrice float64, refIndex, monitorIndex int, alpha float64, getConsFunc Conservation) []float64 {
	_poolReserves := make([]float64, len(poolReserves))
	copy(_poolReserves, poolReserves)
	rvec := make([]float64, 2)
	rvec[0] = _poolReserves[refIndex]
	rvec[1] = _poolReserves[monitorIndex]
	if refIndex < monitorIndex {
		rvec[0] = _poolReserves[monitorIndex]
		rvec[1] = _poolReserves[refIndex]
	}

	numThreshold := math.Pow10(10)
	for i := 0; i < a.opts.MaxIter; i++ {
		if a.opts.Ftol >= numThreshold {
			break
		}

		var valDf []float64
		valDf = append(valDf, a.GetSpotPrice(_poolReserves, poolInvariant, refIndex, getConsFunc)[monitorIndex]-targetPrice)
		valDf = append(valDf, getConsFunc(_poolReserves, poolInvariant, []float64{}))
		jacobian := a.GetJacobian(_poolReserves, poolInvariant, refIndex, monitorIndex, "reduced", getConsFunc)
		if jacobian == nil {
			return nil
		}

		jacInv, err := InverseMatrix(jacobian)
		if err != nil {
			fmt.Println(err)
			return nil
		}

		fMatrix := mat.NewDense(2, 1, valDf)
		var jacMul mat.Dense
		jacMul.Mul(jacInv, fMatrix)
		matrix := MulWithNumber(&jacMul, alpha)
		rvecNew := MinusSlice(rvec, matrix.RawMatrix().Data)
		rvec = rvecNew

		_poolReserves[refIndex] = rvecNew[1]
		_poolReserves[monitorIndex] = rvecNew[0]
		if refIndex < monitorIndex {
			_poolReserves[refIndex] = rvecNew[0]
			_poolReserves[monitorIndex] = rvecNew[1]
		}

		numThreshold = math.Abs(a.GetSpotPrice(_poolReserves, poolInvariant, refIndex, getConsFunc)[monitorIndex] - targetPrice)
	}

	return _poolReserves
}

func (a *Amm) getAmountOut(poolReserves []float64, poolInvariant, amountIn float64, indexIn, indexOut int, getConsFunc Conservation) float64 {
	alpha := a.opts.ConvergenceRate
	_poolReserves := make([]float64, len(poolReserves))
	copy(_poolReserves, poolReserves)
	_poolReserves[indexIn] = _poolReserves[indexIn] + amountIn
	_poolReserves[indexOut] = 1.0
	reservesOut := _poolReserves[indexOut]
	tolerance := math.Pow(10, -4)
	numThreshold := math.Pow10(10)
	for i := 0; i < a.opts.MaxIter; i++ {
		if tolerance > numThreshold {
			break
		}
		fnc := getConsFunc(_poolReserves, poolInvariant, []float64{})
		dF := a.FirstDerivativeF(_poolReserves, poolInvariant, indexOut, getConsFunc)
		reservesOutNew := reservesOut - alpha*fnc/dF
		numThreshold = math.Abs(reservesOutNew - reservesOut)
		reservesOut = reservesOutNew
		_poolReserves[indexOut] = reservesOut
	}
	amountOut := math.Abs(_poolReserves[indexOut] - poolReserves[indexOut])
	return amountOut
}
