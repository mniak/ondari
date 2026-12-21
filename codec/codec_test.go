package codec_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/mniak/ondari/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type message struct {
	ID   uint16
	Name string
}

func (m *message) MarshalBinary() ([]byte, error) {
	return append(binary.BigEndian.AppendUint16(nil, m.ID), m.Name...), nil
}

func (m *message) UnmarshalBinary(b []byte) error {
	if len(b) < 2 {
		return errors.New("message too short")
	}
	m.ID = binary.BigEndian.Uint16(b)
	m.Name = string(b[2:])
	return nil
}

func TestBytes(t *testing.T) {
	c := codec.Bytes()
	out, err := c.Marshal([]byte("abc"))
	require.NoError(t, err)
	assert.Equal(t, []byte("abc"), out)
	in, err := c.Unmarshal([]byte("xyz"))
	require.NoError(t, err)
	assert.Equal(t, []byte("xyz"), in)
}

func TestString(t *testing.T) {
	c := codec.String()
	out, err := c.Marshal("abc")
	require.NoError(t, err)
	assert.Equal(t, []byte("abc"), out)
	in, err := c.Unmarshal([]byte("xyz"))
	require.NoError(t, err)
	assert.Equal(t, "xyz", in)
}

func TestBinary(t *testing.T) {
	c := codec.Binary[message]()

	out, err := c.Marshal(&message{ID: 258, Name: "hi"})
	require.NoError(t, err)
	assert.Equal(t, []byte{1, 2, 'h', 'i'}, out)

	in, err := c.Unmarshal(out)
	require.NoError(t, err)
	assert.Equal(t, &message{ID: 258, Name: "hi"}, in)

	_, err = c.Unmarshal([]byte{1})
	assert.ErrorContains(t, err, "too short")
}

func TestBinaryUnmarshalReturnsIndependentValues(t *testing.T) {
	c := codec.Binary[message]()
	first, err := c.Unmarshal([]byte{0, 1, 'a'})
	require.NoError(t, err)
	second, err := c.Unmarshal([]byte{0, 2, 'b'})
	require.NoError(t, err)

	assert.Equal(t, uint16(1), first.ID)
	assert.Equal(t, uint16(2), second.ID)
}

func TestFunc(t *testing.T) {
	c := codec.Func(
		func(n int) ([]byte, error) { return []byte{byte(n)}, nil },
		func(b []byte) (int, error) { return int(b[0]), nil },
	)
	out, err := c.Marshal(7)
	require.NoError(t, err)
	in, err := c.Unmarshal(out)
	require.NoError(t, err)
	assert.Equal(t, 7, in)
}

type fakeSender func(ctx context.Context, request []byte) ([]byte, error)

func (f fakeSender) Send(ctx context.Context, request []byte) ([]byte, error) { return f(ctx, request) }

func TestClient(t *testing.T) {
	var sent []byte
	sender := fakeSender(func(_ context.Context, request []byte) ([]byte, error) {
		sent = request
		return []byte{0, 9, 'o', 'k'}, nil
	})
	c := codec.NewClient(sender, codec.String(), codec.Binary[message]())

	got, err := c.Send(context.Background(), "ping")
	require.NoError(t, err)

	assert.Equal(t, []byte("ping"), sent)
	assert.Equal(t, &message{ID: 9, Name: "ok"}, got)
}

func TestClientErrors(t *testing.T) {
	boom := errors.New("boom")
	failingEncode := codec.Func(
		func(string) ([]byte, error) { return nil, boom },
		func(b []byte) (string, error) { return string(b), nil },
	)

	t.Run("marshal request", func(t *testing.T) {
		called := false
		c := codec.NewClient(fakeSender(func(context.Context, []byte) ([]byte, error) { called = true; return nil, nil }), failingEncode, codec.Bytes())
		_, err := c.Send(context.Background(), "x")
		assert.ErrorIs(t, err, boom)
		assert.False(t, called)
	})
	t.Run("transport", func(t *testing.T) {
		c := codec.NewClient(fakeSender(func(context.Context, []byte) ([]byte, error) { return nil, boom }), codec.String(), codec.Bytes())
		_, err := c.Send(context.Background(), "x")
		assert.ErrorIs(t, err, boom)
	})
	t.Run("unmarshal response", func(t *testing.T) {
		c := codec.NewClient(fakeSender(func(context.Context, []byte) ([]byte, error) { return []byte{1}, nil }), codec.String(), codec.Binary[message]())
		got, err := c.Send(context.Background(), "x")
		assert.ErrorContains(t, err, "too short")
		assert.Nil(t, got)
	})
}

func TestHandler(t *testing.T) {
	h := codec.Handler(codec.Binary[message](), codec.String(), func(_ context.Context, m *message) (string, error) {
		return "hello " + m.Name, nil
	})

	out, err := h(context.Background(), []byte{0, 1, 'a', 'n', 'a'})
	require.NoError(t, err)
	assert.Equal(t, "hello ana", string(out))
}

func TestHandlerErrors(t *testing.T) {
	boom := errors.New("boom")

	t.Run("bad request", func(t *testing.T) {
		h := codec.Handler(codec.Binary[message](), codec.String(), func(context.Context, *message) (string, error) {
			t.Fatal("handler must not run")
			return "", nil
		})
		_, err := h(context.Background(), []byte{1})
		assert.ErrorContains(t, err, "too short")
	})
	t.Run("handler failure", func(t *testing.T) {
		h := codec.Handler(codec.String(), codec.String(), func(context.Context, string) (string, error) { return "", boom })
		_, err := h(context.Background(), []byte("x"))
		assert.ErrorIs(t, err, boom)
	})
	t.Run("bad response", func(t *testing.T) {
		failing := codec.Func(
			func(string) ([]byte, error) { return nil, boom },
			func(b []byte) (string, error) { return string(b), nil },
		)
		h := codec.Handler(codec.String(), failing, func(context.Context, string) (string, error) { return "x", nil })
		_, err := h(context.Background(), []byte("x"))
		assert.ErrorIs(t, err, boom)
	})
}
