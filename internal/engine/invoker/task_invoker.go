package invoker

import (
	"encoding/json"
	"fmt"

	"fizz/internal/common"
	"fizz/internal/engine/model"
)

type TaskInvoker struct {
	client *ServiceClient
}

func NewTaskInvoker(client *ServiceClient) *TaskInvoker {
	return &TaskInvoker{client: client}
}

func (t *TaskInvoker) Invoke(serviceName, method, path, body string, timeoutMs int) model.TaskResult {
	resp, err := t.client.Request(serviceName, method, path, []byte(body), timeoutMs)
	if err != nil {
		return model.TaskResultFailed(err.Error())
	}
	return t.parseTaskResult(resp)
}

func (t *TaskInvoker) parseTaskResult(resp *ServiceResponse) model.TaskResult {
	if resp.Status < 200 || resp.Status >= 300 {
		return model.TaskResultFailed(fmt.Sprintf("HTTP %d", resp.Status))
	}

	if len(resp.Body) == 0 {
		return model.TaskResultFailed("Empty response body")
	}

	var apiResp common.ApiResponse[json.RawMessage]
	if err := json.Unmarshal(resp.Body, &apiResp); err != nil {
		return model.TaskResultFailed(fmt.Sprintf("Parse error: %v", err))
	}

	if apiResp.Code != 0 {
		return model.TaskResultFailed(fmt.Sprintf("Error:%d, %s", apiResp.Code, apiResp.Message))
	}

	if apiResp.Data == nil {
		return model.TaskResultFailed("Empty response data")
	}

	var result model.TaskResult
	if err := json.Unmarshal(apiResp.Data, &result); err != nil {
		return model.TaskResultFailed(fmt.Sprintf("Parse result error: %v", err))
	}

	return result
}
