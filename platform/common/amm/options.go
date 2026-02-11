package amm

type Options struct {
	ConvergenceRate float64
	MaxIter         int
	Ftol            float64
}

type Option func(*Options)

func NewOptions(opts ...Option) *Options {
	options := Options{}

	for _, o := range opts {
		o(&options)
	}

	return &options
}

func SetConvergenceRate(val float64) Option {
	return func(o *Options) {
		o.ConvergenceRate = val
	}
}

func SetMaxIter(val int) Option {
	return func(o *Options) {
		o.MaxIter = val
	}
}

func SetFtol(val float64) Option {
	return func(o *Options) {
		o.Ftol = val
	}
}
