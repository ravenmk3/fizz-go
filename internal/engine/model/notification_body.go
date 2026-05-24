package model

type NotificationBody struct {
	JobID          string `json:"jobId"`
	Status         string `json:"status"`
	BizKey         string `json:"bizKey,omitempty"`
	SucceededCount int    `json:"succeededCount"`
	FailedCount    int    `json:"failedCount"`
	CancelledCount int    `json:"cancelledCount"`
	TotalCount     int    `json:"totalCount"`
}
