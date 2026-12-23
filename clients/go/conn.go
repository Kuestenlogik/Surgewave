package surgewave

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// How long a broker at least has to take a request before the connection is given up, however little time the request has.
const stalledWrite = 5 * time.Second

type answer struct {
	payload []byte
	err     error
}

// connection carries many requests to one broker at a time.
type connection struct {
	address string
	conn    net.Conn
	in      *bufio.Reader

	writing sync.Mutex

	mu      sync.Mutex
	pending map[uint32]chan answer
	nextID  uint32
	ended   error
	done    chan struct{}
}

// dial connects and waits for the broker's greeting.
func dial(ctx context.Context, address string, security *tls.Config, timeout time.Duration) (*connection, error) {
	bounded, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	lost := func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: cannot connect to %s: %w", ErrConnectionLost, address, err)
	}

	var conn net.Conn
	var err error
	if security != nil {
		conn, err = (&tls.Dialer{Config: security}).DialContext(bounded, "tcp", address)
	} else {
		conn, err = (&net.Dialer{}).DialContext(bounded, "tcp", address)
	}
	if err != nil {
		return nil, lost(err)
	}
	c := &connection{
		address: address, conn: conn, in: bufio.NewReaderSize(conn, 64*1024),
		pending: map[uint32]chan answer{}, done: make(chan struct{}),
	}
	stop := context.AfterFunc(bounded, func() { conn.Close() })
	_, err = conn.Write(append([]byte(magic), protocolVersion))
	if err == nil {
		var greeting frame
		greeting, err = c.readFrame()
		if err == nil && (greeting.operation != opHandshake || len(greeting.payload) == 0 || greeting.payload[0] != protocolVersion) {
			err = ErrProtocol
		}
	}
	if !stop() && err == nil {
		err = context.Cause(bounded)
	}
	if err != nil {
		conn.Close()
		return nil, lost(err)
	}
	go c.receive()
	return c, nil
}

func (c *connection) usable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ended == nil
}

// request sends what w has and returns the payload of the answer. The context has a deadline.
func (c *connection) request(ctx context.Context, operation opCode, w *writer) ([]byte, error) {
	if w.err != nil {
		return nil, w.err
	}
	if size := len(w.buf) - requestHeaderSize; size > maxPayload {
		return nil, fmt.Errorf("a request of %d bytes is larger than the protocol takes (%d)", size, maxPayload)
	}
	waiting := make(chan answer, 1)
	c.mu.Lock()
	if c.ended != nil {
		c.mu.Unlock()
		return nil, c.ended
	}
	c.nextID++
	if c.nextID == 0 { // is the greeting's
		c.nextID++
	}
	id := c.nextID
	c.pending[id] = waiting
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	if err := c.write(ctx, id, operation, w.buf); err != nil {
		return nil, err
	}
	select {
	case got := <-waiting:
		return got.payload, got.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *connection) write(ctx context.Context, id uint32, operation opCode, buf []byte) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// The buffer may be sent again, under another id.
	buf[0], buf[1] = 0, 0
	binary.BigEndian.PutUint32(buf[2:], id)
	binary.BigEndian.PutUint16(buf[6:], uint16(operation))
	binary.BigEndian.PutUint32(buf[8:], uint32(len(buf)-requestHeaderSize))
	// A write that is given up ends the connection for every request on it. So a request that runs out of time while it
	// is sent does not end it: only a broker that takes nothing for a while does.
	deadline := time.Now().Add(stalledWrite)
	if callers, bounded := ctx.Deadline(); bounded && callers.After(deadline) {
		deadline = callers
	}
	c.conn.SetWriteDeadline(deadline)
	if _, err := c.conn.Write(buf); err != nil {
		// Part of the frame may be out, so nothing else can follow it.
		return c.end(err)
	}
	return nil
}

type frame struct {
	id        uint32
	operation opCode
	code      ErrorCode
	payload   []byte
}

func (c *connection) readFrame() (frame, error) {
	var header [responseHeaderSize]byte
	if _, err := io.ReadFull(c.in, header[:]); err != nil {
		return frame{}, err
	}
	length := int32(binary.BigEndian.Uint32(header[10:]))
	if length < 0 || length > maxPayload {
		return frame{}, fmt.Errorf("%w: a frame claims %d bytes", ErrProtocol, length)
	}
	f := frame{
		id:        binary.BigEndian.Uint32(header[2:]),
		operation: opCode(binary.BigEndian.Uint16(header[6:])),
		code:      ErrorCode(binary.BigEndian.Uint16(header[8:])),
		payload:   make([]byte, length),
	}
	if _, err := io.ReadFull(c.in, f.payload); err != nil {
		return frame{}, err
	}
	if header[0]&flagCompressed != 0 {
		var err error
		if f.payload, err = decompress(f.payload); err != nil {
			return frame{}, err
		}
	}
	return f, nil
}

func (c *connection) receive() {
	defer close(c.done)
	for {
		f, err := c.readFrame()
		if err != nil {
			c.end(err)
			return
		}
		got := answer{payload: f.payload}
		if f.code != 0 {
			got = answer{err: &BrokerError{Code: f.code, Message: messageIn(f)}}
		}
		c.mu.Lock()
		waiting := c.pending[f.id]
		delete(c.pending, f.id)
		c.mu.Unlock()
		if waiting != nil {
			waiting <- got
		}
	}
}

// messageIn finds the words of a refusal, which only an error frame has.
func messageIn(f frame) string {
	if f.operation != opError {
		return ""
	}
	return newReader(f.payload).string()
}

// end closes the connection and fails what waits. The first reason is the one that counts.
func (c *connection) end(reason error) error {
	c.conn.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended == nil {
		if errors.Is(reason, io.EOF) || errors.Is(reason, io.ErrUnexpectedEOF) {
			reason = errors.New("the broker closed it")
		}
		c.ended = fmt.Errorf("%w: %s: %w", ErrConnectionLost, c.address, reason)
		for id, waiting := range c.pending {
			delete(c.pending, id)
			waiting <- answer{err: c.ended}
		}
	}
	return c.ended
}

func (c *connection) close() {
	c.end(ErrClosed)
	<-c.done
}
