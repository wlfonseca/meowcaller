package meowcaller

import (
	"math/rand"
	"sort"
	"testing"
	"time"
)

type playoutTestSink struct{ frames [][]float32 }

func (s *playoutTestSink) WriteFrame(frame []float32) error {
	s.frames = append(s.frames, append([]float32(nil), frame...))
	return nil
}
func (s *playoutTestSink) Close() error { return nil }

func tone(v float32) []float32 { return constantPCM(FrameSamples, v) }

func ticks(p *audioPlayoutBuffer, n int) (out [][]float32) {
	for range n {
		out = append(out, p.Next())
	}
	return out
}

// Fala com pausas em que o celular manda um pacote a cada 7 blocos, com a rede oscilando:
// nenhuma palavra pode ter silêncio dentro nem perder bloco.
func TestAudioPlayoutKeepsWordsWholeAcrossDTX(t *testing.T) {
	for _, jitter := range []int{0, 20, 60, 110} {
		rnd := rand.New(rand.NewSource(7))
		const n = 2000
		words := make([]int, n)
		total := 0
		for i := 5; i < n-40; i += 3 + rnd.Intn(23) {
			total++
			for end := i + 2 + rnd.Intn(11); i < end; i++ {
				words[i] = total
			}
		}
		type packet struct{ at, i int }
		var packets []packet
		quiet, last := 0, 0
		for i, w := range words {
			if w != 0 {
				quiet = 0
			} else if quiet++; quiet%7 != 0 {
				continue
			}
			at := i*60 + 40
			if jitter > 0 {
				at += rnd.Intn(jitter)
			}
			last = max(at, last) // canal em ordem: o fora de ordem cai no lateAudioFilter
			packets = append(packets, packet{last, i})
		}
		sort.SliceStable(packets, func(a, b int) bool { return packets[a].at < packets[b].at })

		p := newAudioPlayoutBuffer()
		played := map[int][]int{}
		k := 0
		for tick := 0; tick < n+20; tick++ {
			for ; k < len(packets) && packets[k].at <= tick*60; k++ {
				w := words[packets[k].i]
				p.Push(uint16(k), uint32(packets[k].i*FrameSamples), tone(float32(w)/1000), time.UnixMilli(int64(packets[k].at)))
			}
			if out := p.Next(); out != nil && p.last != nil && out[FrameSamples/2] > 0.0005 {
				w := int(out[FrameSamples/2]*1000 + 0.5)
				played[w] = append(played[w], tick)
			}
		}
		broken := 0
		for w := 4; w <= total; w++ { // abaixo de 0.003 o teste conta como silêncio
			size := 0
			for _, v := range words {
				if v == w {
					size++
				}
			}
			at := played[w]
			if len(at) < size {
				t.Errorf("jitter %d: palavra %d tocou %d de %d blocos", jitter, w, len(at), size)
			} else if at[len(at)-1]-at[0]+1 != len(at) {
				broken++
			}
		}
		// Só a primeira oscilação grande pode abrir um buraco; depois a folga cobre.
		if limit := map[int]int{110: 3}[jitter]; broken > limit {
			t.Errorf("jitter %d: %d de %d palavras quebradas", jitter, broken, total)
		}
		if p.stats.Lost != 0 || p.stats.Pauses == 0 || p.stats.Packets != len(packets) {
			t.Errorf("jitter %d: medidas %+v", jitter, p.stats)
		}
	}
}

func TestAudioPlayoutDoesNotHoldLastFrame(t *testing.T) {
	p := newAudioPlayoutBuffer()
	p.Push(1, 0, tone(0.1), time.Time{})
	p.Push(2, FrameSamples, tone(0.2), time.Time{})
	out := ticks(p, 5)
	if out[0] != nil || out[1] != nil || out[2][0] != 0.1 || out[3][0] != 0.2 {
		t.Fatalf("o último bloco esperou outro pacote")
	}
}

func TestAudioPlayoutConcealsLossButNotPause(t *testing.T) {
	loss := newAudioPlayoutBuffer()
	loss.Push(1, 0, tone(0.5), time.Time{})
	loss.Push(4, 3*FrameSamples, tone(0.5), time.Time{})
	out := ticks(loss, 6)[2:]
	if out[1][0] == 0 || !silentPCM(out[2]) || out[3][0] != 0.5 {
		t.Fatal("perda: esperado repetir um bloco, calar e voltar no lugar certo")
	}
	if loss.stats.Lost != 2 || loss.stats.Concealed != 1 || loss.stats.Pauses != 0 {
		t.Fatalf("medidas da perda = %+v", loss.stats)
	}
	pause := newAudioPlayoutBuffer()
	pause.Push(1, 0, tone(0.5), time.Time{})
	pause.Push(2, 3*FrameSamples, tone(0.5), time.Time{})
	out = ticks(pause, 6)[2:]
	if !silentPCM(out[1]) || pause.stats.Pauses != 1 || pause.stats.Concealed != 0 {
		t.Fatalf("pausa: esperado silêncio, medidas %+v", pause.stats)
	}
}

func TestAudioPlayoutLateSpeechIsPlayedAndDelayShrinksInSilence(t *testing.T) {
	p := newAudioPlayoutBuffer()
	p.Push(1, 0, tone(0.5), time.Time{})
	ticks(p, 6) // passou da hora do segundo
	p.Push(2, FrameSamples, tone(0.4), time.Time{})
	if out := p.Next(); out[0] != 0.4 || p.stats.Late != 1 || p.delay != 3*FrameSamples {
		t.Fatalf("fala atrasada: primeiro %v, medidas %+v, folga %d", out[0], p.stats, p.delay)
	}
	p.Push(3, 20*FrameSamples, tone(0), time.Time{})
	p.Next()
	if behind := int(p.newest.end() - p.next); behind > p.delay+FrameSamples {
		t.Fatalf("atraso de %d amostras não saiu no silêncio", behind)
	}
}

func TestAudioPlayoutShortAndMultiFramePackets(t *testing.T) {
	p := newAudioPlayoutBuffer()
	p.Push(1, 0, constantPCM(2*FrameSamples, 0.2), time.Time{}) // contêiner 0x92 com dois quadros
	for i := range 3 {                                          // três de 20 ms
		p.Push(uint16(2+i), uint32(2*FrameSamples+i*320), constantPCM(320, 0.3), time.Time{})
	}
	out := ticks(p, 5)[2:]
	if out[0][959] != 0.2 || out[1][959] != 0.2 || out[2][0] != 0.3 || out[2][959] != 0.3 {
		t.Fatal("pacote com vários quadros ou quadros curtos fora do lugar")
	}
}

func TestAudioPlayoutTimestampWrapAndRestart(t *testing.T) {
	p := newAudioPlayoutBuffer()
	p.Push(65535, ^uint32(0)-FrameSamples+1, tone(0.1), time.Time{})
	p.Push(0, 0, tone(0.2), time.Time{})
	if out := ticks(p, 4); out[2][0] != 0.1 || out[3][0] != 0.2 {
		t.Fatal("volta do timestamp quebrou a ordem")
	}
	p.Push(1, audioPlayoutMaxGapSamples+1+FrameSamples, tone(0.3), time.Time{})
	if p.started || p.Next() != nil {
		t.Fatal("fluxo novo devia refazer a folga")
	}
}

func TestAudioPlayoutDrainHandsOffBufferedFrames(t *testing.T) {
	p, sink := newAudioPlayoutBuffer(), &playoutTestSink{}
	p.Push(1, 0, tone(0.2), time.Time{})
	p.Push(2, FrameSamples, tone(0.3), time.Time{})
	if err := p.Drain(sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.frames) != 2 || sink.frames[0][0] != 0.2 || sink.frames[1][0] != 0.3 || p.started || len(p.frames) != 0 {
		t.Fatalf("drain entregou %d blocos", len(sink.frames))
	}
}
