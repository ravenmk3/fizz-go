package invoker

import (
	"bytes"
	"fmt"
	"io"
	log "github.com/sirupsen/logrus"
	"net/http"
	"net/url"
	"time"

	"fizz/internal/engine/discovery"
)

type ServiceClient struct {
	httpClient   *http.Client
	loadBalancer *discovery.ServiceLoadBalancer
}

func NewServiceClient(httpClient *http.Client, loadBalancer *discovery.ServiceLoadBalancer) *ServiceClient {
	return &ServiceClient{
		httpClient:   httpClient,
		loadBalancer: loadBalancer,
	}
}

type ServiceResponse struct {
	Status  int
	Headers http.Header
	Body    []byte
}

type ServiceUnavailableError struct {
	ServiceName string
}

func (e *ServiceUnavailableError) Error() string {
	return fmt.Sprintf("Service unavailable: %s", e.ServiceName)
}

func (c *ServiceClient) Request(serviceName, method, path string, body []byte, timeoutMs int) (*ServiceResponse, error) {
	method = validateMethod(method)

	instance := c.loadBalancer.Resolve(serviceName)
	if instance == nil {
		return nil, &ServiceUnavailableError{ServiceName: serviceName}
	}

	uri := instance.URI().ResolveReference(&url.URL{Path: path})

	req, err := http.NewRequest(method, uri.String(), bytes.NewReader(body))
	if err != nil {
		c.loadBalancer.RecordFailure(*instance)
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	if timeoutMs > 0 {
		client := *c.httpClient
		client.Timeout = time.Duration(timeoutMs) * time.Millisecond
		resp, err := client.Do(req)
		if err != nil {
			c.loadBalancer.RecordFailure(*instance)
			return nil, err
		}
		defer resp.Body.Close()
		return c.readResponse(resp, instance)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.loadBalancer.RecordFailure(*instance)
		return nil, err
	}
	defer resp.Body.Close()

	return c.readResponse(resp, instance)
}

func (c *ServiceClient) readResponse(resp *http.Response, instance *discovery.ServiceInstance) (*ServiceResponse, error) {
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		c.loadBalancer.RecordFailure(*instance)
		return nil, err
	}

	c.loadBalancer.RecordSuccess(*instance)

	return &ServiceResponse{
		Status:  resp.StatusCode,
		Headers: resp.Header,
		Body:    respBody,
	}, nil
}

func validateMethod(method string) string {
	switch method {
	case "POST", "PUT":
		return method
	default:
		log.WithField("method", method).Warn("Invalid HTTP method, defaulting to POST")
		return "POST"
	}
}
