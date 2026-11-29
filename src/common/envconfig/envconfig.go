package envconfig

import (
	"errors"
	"fmt"
	"os"
	"strconv"
)

type Reader struct {
	errs []error
}

func (r *Reader) String(name string) string {
	value := os.Getenv(name)
	if value == "" {
		r.errs = append(r.errs, fmt.Errorf("%s environment variable is required", name))
	}
	return value
}

func (r *Reader) Int(name string) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s environment variable is required and must be a number", name))
	}
	return value
}

func (r *Reader) StringOr(name string, def string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return def
}

func (r *Reader) IntOr(name string, def int) int {
	value := os.Getenv(name)
	if value == "" {
		return def
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s environment variable must be a number", name))
	}
	return n
}

func (r *Reader) Err() error {
	return errors.Join(r.errs...)
}
