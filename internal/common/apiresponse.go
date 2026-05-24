package common

type ApiResponse[T any] struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data,omitempty"`
}

func Success[T any](data T) *ApiResponse[T] {
	return &ApiResponse[T]{Code: 0, Message: "success", Data: data}
}

func SuccessEmpty() *ApiResponse[any] {
	return &ApiResponse[any]{Code: 0, Message: "success", Data: nil}
}

func Error(code int, message string) *ApiResponse[any] {
	return &ApiResponse[any]{Code: code, Message: message, Data: nil}
}
