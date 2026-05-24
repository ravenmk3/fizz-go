package discovery

import (
	"fmt"
	"net/url"
)

type ServiceInstance struct {
	Scheme string
	Host   string
	Port   int
}

func (s ServiceInstance) URI() *url.URL {
	return &url.URL{
		Scheme: s.Scheme,
		Host:   fmt.Sprintf("%s:%d", s.Host, s.Port),
	}
}
