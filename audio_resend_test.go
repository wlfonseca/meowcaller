package meowcaller

import (
	"bytes"
	"testing"
)

func TestSentAudioReturnsTheSamePacketAcrossTheSequenceWrap(t *testing.T) {
	var s sentAudio
	packet := func(seq uint16) []byte { return []byte{0x90, 0x78, byte(seq >> 8), byte(seq), byte(seq * 3)} }
	for i := 0; i < 300; i++ {
		seq := uint16(65400 + i)
		s.add(seq, packet(seq))
	}
	last := uint16(65400 + 299 - 65536)
	for i := uint16(0); i < 128; i++ {
		if got := s.get(last - i); !bytes.Equal(got, packet(last-i)) {
			t.Fatalf("seq %d: %x", last-i, got)
		}
	}
	if s.get(last-128) != nil || s.get(last+1) != nil {
		t.Fatal("answered with a packet that is not the one asked for")
	}
}
