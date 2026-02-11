package amm

type Amm struct {
	opts *Options
}

type Params struct {
	PoolReserves  []float64
	PoolInvariant float64
	Conservation  Conservation
}

type Conservation func(poolReserves []float64, poolInvariant float64, deltaReserves []float64) float64

func New(opts ...Option) *Amm {
	options := NewOptions(opts...)
	if options.ConvergenceRate == 0 {
		options.ConvergenceRate = 1.0
	}

	if options.MaxIter == 0 {
		options.MaxIter = 500
	}

	if options.Ftol == 0 {
		options.Ftol = 1e-8
	}

	return &Amm{
		opts: options,
	}
}
