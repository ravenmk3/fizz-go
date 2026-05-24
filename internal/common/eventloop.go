package common

import (
	log "github.com/sirupsen/logrus"
	"sync"
	"time"
)

type EventLoopState int

const (
	EventLoopNew EventLoopState = iota
	EventLoopRunning
	EventLoopShuttingDown
	EventLoopTerminated
)

var shutdownSignal = new(struct{})

type Started struct{}
type Idle struct{}
type PreShutdown struct{}
type Terminated struct{}

type EventLoop struct {
	Name     string
	IdleMs   int
	Handler  func(interface{})

	events     chan interface{}
	state      EventLoopState
	stateMu    sync.RWMutex
	terminated chan struct{}
}

func NewEventLoop(name string, idleMs int, handler func(interface{})) *EventLoop {
	if idleMs < 10 {
		idleMs = 10
	}
	return &EventLoop{
		Name:       name,
		IdleMs:     idleMs,
		Handler:    handler,
		events:     make(chan interface{}, 1024),
		state:      EventLoopNew,
		terminated: make(chan struct{}),
	}
}

func (el *EventLoop) State() EventLoopState {
	el.stateMu.RLock()
	defer el.stateMu.RUnlock()
	return el.state
}

func (el *EventLoop) setState(s EventLoopState) {
	el.stateMu.Lock()
	defer el.stateMu.Unlock()
	el.state = s
}

func (el *EventLoop) Start() {
	if !el.compareAndSwapState(EventLoopNew, EventLoopRunning) {
		return
	}
	go el.run()
}

func (el *EventLoop) Shutdown() <-chan struct{} {
	if el.compareAndSwapState(EventLoopNew, EventLoopTerminated) {
		close(el.terminated)
		return el.terminated
	}

	el.stateMu.Lock()
	prev := el.state
	if prev == EventLoopRunning {
		el.state = EventLoopShuttingDown
	}
	el.stateMu.Unlock()

	if prev == EventLoopTerminated || prev == EventLoopShuttingDown {
		return el.terminated
	}
	if prev != EventLoopRunning {
		return el.terminated
	}

	log.Info(el.Name + " - Event loop shutdown requested")
	el.enqueue(shutdownSignal)
	return el.terminated
}

func (el *EventLoop) Enqueue(event interface{}) {
	select {
	case el.events <- event:
	default:
		log.Warn(el.Name + " - Event queue full, dropping event")
	}
}

func (el *EventLoop) compareAndSwapState(old, new EventLoopState) bool {
	el.stateMu.Lock()
	defer el.stateMu.Unlock()
	if el.state == old {
		el.state = new
		return true
	}
	return false
}

func (el *EventLoop) run() {
	log.Info(el.Name + " - Event loop started")
	el.dispatch(Started{})

	for el.State() == EventLoopRunning {
		timer := time.NewTimer(time.Duration(el.IdleMs) * time.Millisecond)
		select {
		case msg := <-el.events:
			timer.Stop()
			el.dispatch(msg)
		case <-timer.C:
			el.dispatch(Idle{})
		}
	}
	timer := time.NewTimer(0)
	timer.Stop()

	log.Info(el.Name + " - Event loop shutdown initiated")
	el.dispatch(PreShutdown{})

	drain:
	for {
		select {
		case msg := <-el.events:
			el.dispatch(msg)
		default:
			break drain
		}
	}

	el.dispatch(Terminated{})
	el.setState(EventLoopTerminated)
	log.Info(el.Name + " - Event loop exited")
	close(el.terminated)
}

func (el *EventLoop) dispatch(msg interface{}) {
	if msg == shutdownSignal {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			log.WithField("error", r).Error(el.Name+" - panic in handler")
		}
	}()
	el.Handler(msg)
}

func (el *EventLoop) enqueue(event interface{}) {
	select {
	case el.events <- event:
	default:
		log.Warn(el.Name + " - Event queue full, dropping event")
	}
}
