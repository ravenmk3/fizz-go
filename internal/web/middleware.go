package web

import (
	"net/http"

	"fizz/internal/common"

	"github.com/labstack/echo/v4"
)

func ErrorHandler(err error, c echo.Context) {
	if c.Response().Committed {
		return
	}

	if be, ok := err.(*common.BusinessError); ok {
		c.JSON(be.Code, common.Error(be.Code, be.Message))
		return
	}

	if he, ok := err.(*echo.HTTPError); ok {
		status := he.Code
		message := http.StatusText(status)
		if msg, ok := he.Message.(string); ok {
			message = msg
		}
		c.JSON(status, common.Error(status, message))
		return
	}

	c.JSON(http.StatusInternalServerError, common.Error(500, err.Error()))
}
