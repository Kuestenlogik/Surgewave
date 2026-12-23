package surgewave

import (
	"encoding/binary"
	"fmt"
	"math"
)

// The specification is docs/transport/native-protocol.md.
const (
	magic              = "SRWV"
	protocolVersion    = 1
	requestHeaderSize  = 12
	responseHeaderSize = 14
	maxPayload         = 100 * 1024 * 1024
	flagCompressed     = 0x01
)

type opCode uint16

const (
	opHandshake       opCode = 0x0001
	opGetMetadata     opCode = 0x0004
	opProduce         opCode = 0x0100
	opFetch           opCode = 0x0200
	opCommitOffset    opCode = 0x0300
	opFetchOffset     opCode = 0x0301
	opListOffsets     opCode = 0x0302
	opJoinGroup       opCode = 0x0400
	opSyncGroup       opCode = 0x0401
	opLeaveGroup      opCode = 0x0402
	opHeartbeat       opCode = 0x0403
	opFindCoordinator opCode = 0x0407
	opCreateTopic     opCode = 0x0500
	opDeleteTopic     opCode = 0x0501
	opError           opCode = 0xFF00
)

// writer appends big-endian primitives. What does not fit the protocol is kept as err.
type writer struct {
	buf []byte
	err error
}

// newWriter leaves room for the header of the frame.
func newWriter() *writer { return &writer{buf: make([]byte, requestHeaderSize, 256)} }

func (w *writer) int8(v int8) *writer { w.buf = append(w.buf, byte(v)); return w }
func (w *writer) int16(v int16) *writer {
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v))
	return w
}
func (w *writer) int32(v int32) *writer {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
	return w
}
func (w *writer) int64(v int64) *writer {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
	return w
}

func (w *writer) string(v string) *writer {
	if len(v) > math.MaxInt16 {
		w.err = fmt.Errorf("a string of %d bytes does not fit the protocol, which takes %d", len(v), math.MaxInt16)
		return w
	}
	w.int16(int16(len(v)))
	w.buf = append(w.buf, v...)
	return w
}

func (w *writer) noString() *writer { return w.int16(-1) }

func (w *writer) count16(n int) *writer {
	if n > math.MaxInt16 {
		w.err = fmt.Errorf("%d entries do not fit the protocol, which takes %d", n, math.MaxInt16)
	}
	return w.int16(int16(n))
}

// blob writes nil as a length of -1.
func (w *writer) blob(v []byte) *writer {
	if v == nil {
		return w.int32(-1)
	}
	if len(v) > maxPayload {
		w.err = fmt.Errorf("%d bytes do not fit a request, which takes %d", len(v), maxPayload)
		return w
	}
	w.int32(int32(len(v)))
	w.buf = append(w.buf, v...)
	return w
}

func (w *writer) headers(headers map[string][]byte) *writer {
	w.int32(int32(len(headers)))
	for key, value := range headers {
		w.blob([]byte(key)).blob(value)
	}
	return w
}

// reader reads big-endian primitives. After the first that is not there it reads zeros, and err says so.
type reader struct {
	data []byte
	pos  int
	err  error
}

func newReader(data []byte) *reader { return &reader{data: data} }

func (r *reader) remaining() int { return len(r.data) - r.pos }

func (r *reader) raw(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > r.remaining() {
		r.err = fmt.Errorf("%w: %d bytes expected at %d, %d left", ErrProtocol, n, r.pos, r.remaining())
		return nil
	}
	start := r.pos
	r.pos += n
	return r.data[start:r.pos:r.pos]
}

func (r *reader) uint16() uint16 {
	if b := r.raw(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *reader) int32() int32 {
	if b := r.raw(4); b != nil {
		return int32(binary.BigEndian.Uint32(b))
	}
	return 0
}

func (r *reader) int64() int64 {
	if b := r.raw(8); b != nil {
		return int64(binary.BigEndian.Uint64(b))
	}
	return 0
}

func (r *reader) string() string {
	if n := int(int16(r.uint16())); n > 0 {
		return string(r.raw(n))
	}
	return ""
}

// blob returns a part of the frame, and nil for a length of -1.
func (r *reader) blob() []byte {
	if n := r.int32(); n >= 0 {
		return r.raw(int(n))
	}
	return nil
}

// count reads how many entries follow, each of at least size bytes, so that a wrong count allocates nothing.
func (r *reader) count(n int, size int) int {
	if n < 0 || n > r.remaining()/size {
		if r.err == nil {
			r.err = fmt.Errorf("%w: %d entries do not fit the %d bytes left", ErrProtocol, n, r.remaining())
		}
		return 0
	}
	return n
}

func (r *reader) count16(size int) int { return r.count(int(int16(r.uint16())), size) }
func (r *reader) count32(size int) int { return r.count(int(r.int32()), size) }

func (r *reader) headers() map[string][]byte {
	n := r.count32(8)
	if n == 0 {
		return nil
	}
	headers := make(map[string][]byte, n)
	for range n {
		key := string(r.blob())
		headers[key] = r.blob()
	}
	return headers
}

// decompress reads an LZ4 block behind its original size, which a frame with the compressed flag carries.
func decompress(payload []byte) ([]byte, error) {
	r := newReader(payload)
	size := r.int32()
	if r.err != nil {
		return nil, r.err
	}
	if size < 0 || size > maxPayload {
		return nil, fmt.Errorf("%w: a compressed payload claims %d bytes", ErrProtocol, size)
	}
	return decompressBlock(payload[4:], int(size))
}

func decompressBlock(block []byte, size int) ([]byte, error) {
	damaged := func(what string) ([]byte, error) {
		return nil, fmt.Errorf("%w: a damaged LZ4 block, %s", ErrProtocol, what)
	}
	// A block is at most 255 times as large as it was; more is not worth allocating for.
	if size > 255*len(block)+64 {
		return damaged("too short for what it claims")
	}
	out := make([]byte, 0, size)
	pos := 0
	rest := func(length int) (int, bool) {
		for {
			if pos >= len(block) {
				return 0, false
			}
			more := int(block[pos])
			pos++
			length += more
			if more != 255 {
				return length, true
			}
		}
	}
	for pos < len(block) {
		token := block[pos]
		pos++
		literals, ok := int(token>>4), true
		if literals == 15 {
			if literals, ok = rest(literals); !ok {
				return damaged("it ends in a length")
			}
		}
		if literals > len(block)-pos || literals > size-len(out) {
			return damaged("literals beyond its end")
		}
		out = append(out, block[pos:pos+literals]...)
		pos += literals
		if pos == len(block) {
			break // the last sequence has literals only
		}
		if len(block)-pos < 2 {
			return damaged("it ends in a distance")
		}
		distance := int(binary.LittleEndian.Uint16(block[pos:]))
		pos += 2
		length := int(token & 15)
		if length == 15 {
			if length, ok = rest(length); !ok {
				return damaged("it ends in a length")
			}
		}
		length += 4
		if distance == 0 || distance > len(out) {
			return damaged("a match before its beginning")
		}
		if length > size-len(out) {
			return damaged("larger than it says")
		}
		for length > 0 { // a match that overlaps itself is a pattern that repeats
			n := min(length, distance)
			start := len(out) - distance
			out = append(out, out[start:start+n]...)
			length -= n
		}
	}
	if len(out) != size {
		return damaged("smaller than it says")
	}
	return out, nil
}

// murmur2 is Kafka's hash of a key.
func murmur2(data []byte) uint32 {
	const m = 0x5bd1e995
	h := uint32(0x9747b28c) ^ uint32(len(data))
	for ; len(data) >= 4; data = data[4:] {
		k := binary.LittleEndian.Uint32(data) * m
		k ^= k >> 24
		h = h*m ^ k*m
	}
	switch len(data) {
	case 3:
		h ^= uint32(data[2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[0])
		h *= m
	}
	h ^= h >> 13
	h *= m
	return h ^ h>>15
}

// partitionOf is the partition Kafka's own clients choose for a key.
func partitionOf(key []byte, partitions int32) int32 {
	return int32(murmur2(key)&math.MaxInt32) % partitions
}
