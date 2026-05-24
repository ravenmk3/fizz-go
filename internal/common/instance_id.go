package common

import (
	"sync"
)

var (
	instanceID     string
	instanceIDOnce sync.Once
)

func InstanceID() string {
	instanceIDOnce.Do(func() {
		instanceID = UuidHex()
	})
	return instanceID
}
