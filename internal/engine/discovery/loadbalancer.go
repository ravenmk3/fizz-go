package discovery

import (
	log "github.com/sirupsen/logrus"
	"sync"
	"sync/atomic"
	"time"
)

type ServiceHealthIndicator interface {
	IsAvailable(serviceName string) bool
}

const (
	failureThreshold   = 10
	probationSuccesses = 10
	recoveryDuration   = 30 * time.Second
)

type ServiceLoadBalancer struct {
	discovery     ServiceDiscovery
	failureCounts map[ServiceInstance]*atomic.Int32
	states        map[ServiceInstance]*instanceState
	roundRobin    map[string]*atomic.Int32
	mu            sync.Mutex
}

type instanceState struct {
	unavailableSince   time.Time
	probation          bool
	probationSuccesses int32
}

func NewServiceLoadBalancer(discovery ServiceDiscovery) *ServiceLoadBalancer {
	return &ServiceLoadBalancer{
		discovery:     discovery,
		failureCounts: make(map[ServiceInstance]*atomic.Int32),
		states:        make(map[ServiceInstance]*instanceState),
		roundRobin:    make(map[string]*atomic.Int32),
	}
}

func (lb *ServiceLoadBalancer) Resolve(serviceName string) *ServiceInstance {
	instances := lb.discovery.GetInstances(serviceName)

	var available []ServiceInstance
	for _, inst := range instances {
		if lb.isInstanceAvailable(inst) {
			available = append(available, inst)
		}
	}

	if len(available) == 0 {
		return nil
	}

	lb.mu.Lock()
	counter, ok := lb.roundRobin[serviceName]
	if !ok {
		counter = &atomic.Int32{}
		lb.roundRobin[serviceName] = counter
	}
	lb.mu.Unlock()

	idx := int(counter.Add(1)-1) % len(available)
	if idx < 0 {
		idx = 0
	}
	return &available[idx]
}

func (lb *ServiceLoadBalancer) RecordSuccess(instance ServiceInstance) {
	lb.mu.Lock()
	state, ok := lb.states[instance]
	if !ok {
		delete(lb.failureCounts, instance)
		lb.mu.Unlock()
		return
	}
	if state.probation {
		state.probationSuccesses++
		if state.probationSuccesses >= probationSuccesses {
			delete(lb.states, instance)
			delete(lb.failureCounts, instance)
			log.WithField("uri", instance.URI().String()).Info("Instance fully recovered")
		}
	}
	lb.mu.Unlock()
}

func (lb *ServiceLoadBalancer) RecordFailure(instance ServiceInstance) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	state, hasState := lb.states[instance]
	if hasState && state.probation {
		state.probation = false
		state.unavailableSince = time.Now()
		state.probationSuccesses = 0
		log.WithField("uri", instance.URI().String()).Warn("Instance returned to unavailable during probation")
		return
	}

	counter, ok := lb.failureCounts[instance]
	if !ok {
		counter = &atomic.Int32{}
		lb.failureCounts[instance] = counter
	}
	count := counter.Add(1)

	if int(count) >= failureThreshold {
		if _, exists := lb.states[instance]; !exists {
			lb.states[instance] = &instanceState{
				unavailableSince: time.Now(),
				probation:        false,
			}
			log.WithFields(log.Fields{"uri": instance.URI().String(), "count": count}).Warn("Instance marked unavailable after failures")
		}
	}
}

func (lb *ServiceLoadBalancer) IsAvailable(serviceName string) bool {
	for _, inst := range lb.discovery.GetInstances(serviceName) {
		if lb.isInstanceAvailable(inst) {
			return true
		}
	}
	return false
}

func (lb *ServiceLoadBalancer) isInstanceAvailable(instance ServiceInstance) bool {
	lb.mu.Lock()
	state, ok := lb.states[instance]
	lb.mu.Unlock()

	if !ok {
		return true
	}

	lb.mu.Lock()
	defer lb.mu.Unlock()

	state = lb.states[instance]

	if !state.probation {
		elapsed := time.Since(state.unavailableSince)
		if elapsed < recoveryDuration {
			return false
		}
		state.probation = true
		state.probationSuccesses = 0
		log.WithField("uri", instance.URI().String()).Info("Instance entered probation")
	}
	return true
}
