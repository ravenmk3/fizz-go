package discovery

import (
	"sync"
	"time"

	"fizz/internal/domain"
)

type ServiceDiscovery interface {
	GetInstances(serviceName string) []ServiceInstance
}

type DbServiceDiscovery struct {
	repo  *domain.ServiceInstanceRepository
	mu    sync.RWMutex
	cache map[string]cachedInstances
}

type cachedInstances struct {
	instances  []ServiceInstance
	expireTime time.Time
}

func NewDbServiceDiscovery(repo *domain.ServiceInstanceRepository) *DbServiceDiscovery {
	return &DbServiceDiscovery{
		repo:  repo,
		cache: make(map[string]cachedInstances),
	}
}

func (d *DbServiceDiscovery) GetInstances(serviceName string) []ServiceInstance {
	d.mu.RLock()
	cached, ok := d.cache[serviceName]
	d.mu.RUnlock()

	if ok && time.Now().Before(cached.expireTime) {
		return cached.instances
	}

	entities, err := d.repo.FindAllByServiceName(serviceName)
	if err != nil {
		if ok {
			return cached.instances
		}
		return nil
	}

	instances := make([]ServiceInstance, 0, len(entities))
	for _, e := range entities {
		instances = append(instances, ServiceInstance{
			Scheme: e.Scheme,
			Host:   e.Host,
			Port:   e.Port,
		})
	}

	d.mu.Lock()
	d.cache[serviceName] = cachedInstances{
		instances:  instances,
		expireTime: time.Now().Add(60 * time.Second),
	}
	d.mu.Unlock()

	return instances
}
