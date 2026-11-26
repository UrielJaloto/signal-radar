package identifier

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"time"
)

const (
	randomBytes    = 10
	versionSeven   = 0x70
	variantRFC9562 = 0x80
	lowNibble      = 0x0f
	lowSixBits     = 0x3f
)

type nowReader interface {
	Now() time.Time
}

type Stamper struct {
	clock  nowReader
	random io.Reader
}

func NewStamper(clock nowReader, random io.Reader) Stamper {
	return Stamper{clock: clock, random: random}
}

func (s Stamper) Now() time.Time {
	return s.clock.Now()
}

func (s Stamper) GenerateID() string {
	var entropy [randomBytes]byte
	if _, err := io.ReadFull(s.random, entropy[:]); err != nil {
		panic(fmt.Errorf("reading random bytes for an id: %w", err))
	}
	var id [16]byte
	var milliseconds [8]byte
	binary.BigEndian.PutUint64(milliseconds[:], uint64(s.clock.Now().UnixMilli()))
	copy(id[:6], milliseconds[2:])
	id[6] = versionSeven | entropy[0]&lowNibble
	id[7] = entropy[1]
	id[8] = variantRFC9562 | entropy[2]&lowSixBits
	copy(id[9:], entropy[3:])
	return formatCanonical(id)
}

func formatCanonical(id [16]byte) string {
	text := hex.EncodeToString(id[:])
	return text[0:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:]
}
