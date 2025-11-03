//go:build ignore
// +build ignore

package main

// This file contains a separate utility program - it should be run separately
// To run: go run cmd_uuid_convert.go

import (
	"fmt"

	"github.com/google/uuid"
)

func main() {
	bytes := [16]byte{13, 123, 106, 20, 121, 170, 180, 64, 40, 55, 186, 169, 254, 193, 43, 219}
	u, err := uuid.FromBytes(bytes[:])
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	fmt.Printf("UUID: %s\n", u.String())
	fmt.Printf("UUID (with dashes): %s\n", u.String())
	fmt.Printf("UUID (uppercase): %s\n", fmt.Sprintf("%X-%X-%X-%X-%X", bytes[0:4], bytes[4:6], bytes[6:8], bytes[8:10], bytes[10:16]))
}
