package influx

type Options struct {
	ServerUrl       string
	Token           string
	OrgName         string
	BucketName      string
	MeasurementName string
}

func DefaultOptions() *Options {
	return &Options{
		ServerUrl:  "http://localhost:8086",
		Token:      "admin:password",
		OrgName:    "treehouse",
		BucketName: "treehouse-dev",
	}
}

func (o *Options) SetServerURL(url string) *Options {
	o.ServerUrl = url
	return o
}

func (o *Options) SetAuthToken(token string) *Options {
	o.Token = token
	return o
}

func (o *Options) SetOrg(org string) *Options {
	o.OrgName = org
	return o
}
