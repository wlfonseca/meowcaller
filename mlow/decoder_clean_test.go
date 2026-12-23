package mlow

import (
	"encoding/hex"
	"math"
	"testing"
)

// Nenhum quadro bom pode cair na checagem de quadro corrompido.
func TestGoodFramesAreNeverConcealed(t *testing.T) {
	for _, name := range []string{
		"inbound_capture_frames.json", "wasm_derived_frames.json", "wasm_derived_120ms_frames.json",
		"wasm_derived_low_rate_frames.json", "wasm_derived_rate_switch_frames.json",
		"mlow_dtx_off_frames.json", "mlow_120ms_frames.json",
	} {
		var frames []string
		loadJSON(t, name, &frames)
		dec := NewMlowDecoder()
		for _, h := range frames {
			b, err := hex.DecodeString(h)
			if err != nil {
				t.Fatal(err)
			}
			dec.Decode(b)
		}
		if dec.malformed != 0 || dec.droppedUnsupported != 0 {
			t.Errorf("%s: %d concealed, %d unsupported of %d", name, dec.malformed, dec.droppedUnsupported, len(frames))
		}
	}
}

func TestEncodedSilenceAndSpeechDecodeCleanly(t *testing.T) {
	enc, dec := NewMlowEncoder(), NewMlowDecoder()
	tocs := map[byte]int{}
	for n := 0; n < 120; n++ {
		pcm := make([]float32, opusFrameSamps)
		if n >= 40 && n < 80 {
			for i := range pcm {
				x := float64(n*opusFrameSamps+i) / 16000
				pcm[i] = float32(0.2*math.Sin(2*math.Pi*140*x) + 0.1*math.Sin(2*math.Pi*420*x))
			}
		}
		frame, err := enc.Encode(pcm)
		if err != nil {
			t.Fatal(err)
		}
		tocs[frame[0]]++
		dec.Decode(frame)
	}
	t.Logf("toc bytes: %x", tocs)
	if dec.malformed != 0 {
		t.Errorf("%d of our own frames concealed", dec.malformed)
	}
}

func TestMultiframeTimestampAndLimits(t *testing.T) {
	var frames []string
	loadJSON(t, "wasm_derived_frames.json", &frames)
	a, _ := hex.DecodeString(frames[0])
	b, _ := hex.DecodeString(frames[1])
	env := append(append([]byte{0x92, 2, byte(len(a))}, a...), b...)
	dec, bare := NewMlowDecoder(), NewMlowDecoder()
	got := dec.Decode(env)
	want := append(bare.Decode(a), bare.Decode(b)...)
	if len(got) != 1920 || TimestampLead(env) != 960 || TimestampLead(a) != 0 {
		t.Fatalf("%d samples, lead %d/%d", len(got), TimestampLead(env), TimestampLead(a))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("sample %d differs from decoding the two packets alone", i)
		}
	}
	for n := range env {
		NewMlowDecoder().Decode(env[:n])
		TimestampLead(env[:n])
	}
	// Corpo cortado: silêncio, e o próximo bloco bom sai como se o ruim não existisse.
	dec, bare = NewMlowDecoder(), NewMlowDecoder()
	dec.Decode(a)
	bare.Decode(a)
	for _, s := range dec.Decode(b[:len(b)/2]) {
		if s != 0 {
			t.Fatal("cut frame produced sound")
		}
	}
	if dec.Stats().Concealed != 1 {
		t.Fatalf("stats: %+v", dec.Stats())
	}
	x, y := dec.Decode(b), bare.Decode(b)
	for i := range x {
		if x[i] != y[i] {
			t.Fatal("cut frame left a mark on the next one")
		}
	}
}
