package rtp

import (
	"encoding/binary"
	"slices"
	"testing"
)

func nackPacket(first byte, media uint32, fci ...uint16) []byte {
	p := []byte{first, RtcpPtRtpfb, 0, byte(2 + len(fci)/2), 0, 0, 0, 9}
	p = binary.BigEndian.AppendUint32(p, media)
	for _, v := range fci {
		p = binary.BigEndian.AppendUint16(p, v)
	}
	return p
}

func TestParseNacks(t *testing.T) {
	want := []uint16{65534, 65535, 1, 14, 300}
	for _, first := range []byte{0x81, 0x91} {
		p := nackPacket(first, 7, 65534, 1|1<<2|1<<15, 300, 0)
		if got := ParseNacks(p, 7); !slices.Equal(got, want) {
			t.Errorf("first byte %#x: %v, want %v", first, got, want)
		}
		sr := BuildSenderReport(9, &RtcpSenderStats{}, 1000)
		if got := ParseNacks(append(sr[:], p...), 7); !slices.Equal(got, want) {
			t.Errorf("compound: %v", got)
		}
		if got := ParseNacks(p, 8); got != nil {
			t.Errorf("other stream answered: %v", got)
		}
	}
	pli := BuildPictureLossIndication(9, 7, true)
	if got := ParseNacks(pli[:], 7); got != nil {
		t.Errorf("PLI read as NACK: %v", got)
	}
	full := nackPacket(0x91, 7, 0, 0xffff, 100, 0xffff, 200, 0xffff, 300, 0xffff, 400, 0xffff, 500, 0xffff, 600, 0xffff)
	if got := len(ParseNacks(full, 7)); got != maxNackSequences {
		t.Errorf("%d sequences, want the %d cap", got, maxNackSequences)
	}
	for n := range full {
		ParseNacks(full[:n], 7)
		ParseRoundTripMs(full[:n], 7, 1)
	}
}

func TestParseRoundTripMs(t *testing.T) {
	const sentAt = 1_766_450_000_250
	sr := BuildSenderReport(7, &RtcpSenderStats{}, sentAt)
	lsr := binary.BigEndian.Uint32(sr[10:14])
	report := &RtcpReceptionReport{Ssrc: 7, LastSenderReport: lsr, DelaySinceLastSenderReport: 65536 / 2}
	var cname [WhatsappRtcpCnameLen]byte
	peer := BuildSenderReportWithSdesAndReception(9, &RtcpSenderStats{}, sentAt, &cname, report, true)
	if ms, ok := ParseRoundTripMs(peer, 7, sentAt+500+180); !ok || ms < 178 || ms > 182 {
		t.Errorf("round trip %d ms (%v), want 180", ms, ok)
	}
	if _, ok := ParseRoundTripMs(peer, 8, sentAt+680); ok {
		t.Error("report about another stream accepted")
	}
}
