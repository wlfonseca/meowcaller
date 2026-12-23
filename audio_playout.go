package meowcaller

import (
	"time"

	"github.com/purpshell/meowcaller/mlow"
)

// Tocador da voz recebida, no papel do NetEQ do WhatsApp Web: entrega um bloco a cada
// 60 ms, na posição do timestamp RTP. O celular que liga para de transmitir quando
// ninguém fala (DTX, um pacote a cada ~420 ms); tocar só quando chega pacote deixava
// o destino sem folga e cortava a fala na volta de cada pausa.
const (
	audioPlayoutBaseDelay     = 2 * FrameSamples // 120 ms
	audioPlayoutMaxDelay      = 5 * FrameSamples // 300 ms
	audioPlayoutMaxGapSamples = 2 * SampleRate   // salto maior é outro fluxo
	audioPlayoutCalmSamples   = 20 * SampleRate  // sem atraso por 20 s, devolve folga
	audioPlayoutArrivalGap    = 150 * time.Millisecond
)

// InboundAudioStats mede a voz recebida na chegada, antes do tocador.
type InboundAudioStats struct {
	Packets       int
	Lost          int // faltou número de sequência
	Pauses        int // sequência inteira, salto no timestamp: silêncio do outro lado (DTX)
	Late          int // chegou depois da hora e atrasou o tocador
	Concealed     int // blocos cobertos por repetição
	ArrivalGaps   int
	ArrivalGapMax time.Duration
	DelayMax      time.Duration
	OversizedSID  int // "silêncio" grande demais: indício de RED não tratado
	Decode        mlow.DecodeStats
	NacksIn       int           // pedaços da nossa voz que o outro lado pediu de novo
	Resent        int           // desses, os que ainda tínhamos e reenviamos
	RTT           time.Duration // o último medido pelos relatórios do outro lado
}

type audioPlayoutFrame struct {
	seq uint16
	ts  uint32
	pcm []float32
}

func (f audioPlayoutFrame) end() uint32 { return f.ts + uint32(len(f.pcm)) }

type audioPlayoutBuffer struct {
	frames  []audioPlayoutFrame // em ordem: o atrasado cai antes, no lateAudioFilter
	started bool
	waited  int
	next    uint32 // próximo timestamp a tocar
	delay   int
	calm    int
	lastSeq uint16
	last    []float32

	received bool
	newest   audioPlayoutFrame
	at       time.Time
	stats    InboundAudioStats
}

func newAudioPlayoutBuffer() *audioPlayoutBuffer {
	return &audioPlayoutBuffer{delay: audioPlayoutBaseDelay}
}

func (p *audioPlayoutBuffer) Push(seq uint16, ts uint32, pcm []float32, now time.Time) {
	f := audioPlayoutFrame{seq: seq, ts: ts, pcm: pcm}
	p.observe(f, now)
	if p.received {
		if d := int32(ts - p.newest.ts); d <= 0 || d > audioPlayoutMaxGapSamples {
			p.restart()
		}
	}
	p.received, p.newest = true, f
	if p.started && int32(p.next-ts) > 0 {
		if silentPCM(pcm) {
			return
		}
		// Fala atrasada não se perde: o tocador recua e passa a esperar mais.
		p.stats.Late++
		p.delay = min(p.delay+FrameSamples, audioPlayoutMaxDelay)
		p.calm = 0
		if len(p.frames) == 0 {
			p.next = ts
		}
	}
	p.frames = append(p.frames, f)
}

func (p *audioPlayoutBuffer) observe(f audioPlayoutFrame, now time.Time) {
	p.stats.Packets++
	if p.received {
		switch d := int16(f.seq - p.newest.seq); {
		case d > 1 && d < lateAudioWindow:
			p.stats.Lost += int(d) - 1
		case d == 1 && int32(f.ts-p.newest.end()) > 0:
			p.stats.Pauses++
		}
		gap := now.Sub(p.at)
		if gap > audioPlayoutArrivalGap {
			p.stats.ArrivalGaps++
		}
		p.stats.ArrivalGapMax = max(p.stats.ArrivalGapMax, gap)
	}
	p.at = now
}

// Next devolve o bloco de 60 ms da vez, ou nil enquanto a folga inicial não encheu.
func (p *audioPlayoutBuffer) Next() []float32 {
	if !p.started {
		if len(p.frames) == 0 {
			return nil
		}
		if p.waited += FrameSamples; p.waited <= p.delay {
			return nil
		}
		p.started, p.next, p.lastSeq = true, p.frames[0].ts, p.frames[0].seq-1
	}
	if p.calm += FrameSamples; p.calm >= audioPlayoutCalmSamples {
		p.calm = 0
		p.delay = max(p.delay-FrameSamples, audioPlayoutBaseDelay)
	}
	if len(p.frames) > 0 {
		behind := int(int32(p.newest.end() - p.next))
		p.stats.DelayMax = max(p.stats.DelayMax, time.Duration(behind)*time.Second/SampleRate)
		// Atraso acumulado sai no silêncio, nunca no meio da fala.
		if ahead := int(int32(p.frames[0].ts - p.next)); ahead > 0 && p.frames[0].seq == p.lastSeq+1 {
			if extra := min(ahead, behind-p.delay-FrameSamples); extra > 0 {
				p.next += uint32(extra)
			}
		}
	}

	out := make([]float32, FrameSamples)
	end, filled := p.next+FrameSamples, false
	for len(p.frames) > 0 && int32(p.frames[0].ts-end) < 0 {
		f := p.frames[0]
		at := int(int32(f.ts - p.next))
		if at >= 0 {
			copy(out[at:], f.pcm)
		} else if -at < len(f.pcm) {
			copy(out, f.pcm[-at:])
		}
		filled, p.lastSeq = true, f.seq
		if int32(f.end()-end) > 0 {
			break
		}
		p.frames = p.frames[1:]
	}
	paused := len(p.frames) > 0 && p.frames[0].seq == p.lastSeq+1
	if filled {
		p.last = out
	} else if !paused && p.last != nil && !silentPCM(p.last) {
		// shortcut: repete o último bloco sumindo, uma vez; trocar pelo PLC do MLow se a perda pesar.
		for i, s := range p.last {
			out[i] = s * (1 - float32(i)/FrameSamples) * 0.7
		}
		p.stats.Concealed++
		p.last = nil
	} else {
		p.last = nil
	}
	p.next = end
	return out
}

// Drain entrega o que ainda não tocou e volta ao estado inicial.
func (p *audioPlayoutBuffer) Drain(sink AudioSink) error {
	frames := p.frames
	p.restart()
	p.received = false
	if sink == nil {
		return nil
	}
	for _, f := range frames {
		if err := sink.WriteFrame(f.pcm); err != nil {
			return err
		}
	}
	return nil
}

func (p *audioPlayoutBuffer) restart() {
	p.frames, p.last, p.started, p.waited = nil, nil, false, 0
}

func silentPCM(pcm []float32) bool {
	for _, s := range pcm {
		if s > 0.003 || s < -0.003 { // cerca de -50 dB
			return false
		}
	}
	return true
}
