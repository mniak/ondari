package serial_test

import (
	"context"
	"testing"

	"github.com/mniak/ondari/transport/serial"
	"github.com/stretchr/testify/assert"
)

func TestOpenMissingPort(t *testing.T) {
	_, err := serial.Open(context.Background(), "/dev/ondari-missing-port")
	assert.Error(t, err)
}

func TestOpenHonoursCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := serial.NewPort("/dev/ondari-missing-port").Open(ctx)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestPorts(t *testing.T) {
	_, err := serial.Ports()
	assert.NoError(t, err)
}
