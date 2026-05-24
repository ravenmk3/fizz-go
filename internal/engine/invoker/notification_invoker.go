package invoker

import (
	"encoding/json"
	"fmt"

	"fizz/internal/common"
	"fizz/internal/engine/model"
)

type NotificationInvoker struct {
	client *ServiceClient
}

func NewNotificationInvoker(client *ServiceClient) *NotificationInvoker {
	return &NotificationInvoker{client: client}
}

func (n *NotificationInvoker) Notify(serviceName, notifyPath string, body model.NotificationBody, timeoutMs int) error {
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal notification body: %w", err)
	}

	resp, err := n.client.Request(serviceName, "POST", notifyPath, bodyBytes, timeoutMs)
	if err != nil {
		return err
	}

	if resp.Status < 200 || resp.Status >= 300 {
		return fmt.Errorf("HTTP %d", resp.Status)
	}

	var apiResp common.ApiResponse[json.RawMessage]
	if err := json.Unmarshal(resp.Body, &apiResp); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}

	if apiResp.Code != 0 {
		return fmt.Errorf("notification failed: code=%d, message=%s", apiResp.Code, apiResp.Message)
	}

	return nil
}
