package common

import (
	"github.com/google/uuid"
)

func Uuid7Hex() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.New().String()
	}
	return hexString(id)
}

func UuidHex() string {
	return uuid.New().String()
}

func hexString(id uuid.UUID) string {
	var buf [32]byte
	hexEncode(buf[:], id)
	return string(buf[:])
}

func hexEncode(dst []byte, id uuid.UUID) {
	const hexDigits = "0123456789abcdef"
	for i, b := range id {
		dst[i*2] = hexDigits[b>>4]
		dst[i*2+1] = hexDigits[b&0x0f]
	}
}
