//go:build !go1.22

package outbound

import "errors"

type XwanOption struct {
	BasicOption
}

func NewXwan(XwanOption) (ProxyAdapter, error) {
	return nil, errors.New("Xwan requires Go 1.22 or newer")
}
