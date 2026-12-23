package meowcaller

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/purpshell/meowcaller/stun"
)

// O celular manda a voz por um relay à escolha dele; o WhatsApp Web mantém uma conexão por
// relay (WAWebVoipSctpConnectionState). Ouvir só o principal deixava a ligação muda.
func TestE2EVoiceFromSecondaryRelayIsHeardOnceAndOursLeavesByThePrimary(t *testing.T) {
	a, b, d := newSimRelay(t), newSimRelay(t), newSimRelay(t)
	c := startSimCall(t, a, b, d)
	c.waitConnected()
	packets := make([][]byte, 12)
	for i := range packets {
		packets[i] = c.packet(100+uint16(i), uint32(i*FrameSamples), c.voice())
	}
	start := time.Now()
	for i, p := range packets {
		time.Sleep(time.Until(start.Add(time.Duration(i) * 60 * time.Millisecond)))
		b.send(p)
		d.send(p) // repetido por outro relay: toca uma vez só
	}
	c.wait("voz do relay secundário", 3*time.Second, func() bool { return c.sink.loud() >= 11 })
	time.Sleep(400 * time.Millisecond)
	if n := c.sink.loud() - c.stats().Concealed; n > 13 {
		t.Errorf("%d blocos com voz para 12 enviados: tocou repetido", n)
	}
	if s := c.stats(); s.Packets != 12 || s.Lost != 0 {
		t.Errorf("stats = %+v", s)
	}
	carrying := 0
	for _, r := range c.relays {
		if len(r.packets(relay.RelayPacketRtp)) > 0 {
			carrying++
		}
	}
	if carrying != 1 {
		t.Errorf("a nossa voz saiu por %d relays, só o principal deve levar", carrying)
	}
}

// Sem allocate e ping antes do primeiro RTP o relay não encaminha a voz do outro lado.
func TestE2EHandshakeOrderAndBindingReply(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.wait("primeiro RTP", 5*time.Second, func() bool { return len(a.packets(relay.RelayPacketRtp)) > 0 })
	seen := map[uint16]bool{}
	a.mu.Lock()
	for _, p := range a.got {
		if relay.ClassifyRelayPacket(p) == relay.RelayPacketRtp {
			break
		}
		if mt, ok := stun.StunMessageType(p); ok {
			seen[mt] = true
		}
	}
	a.mu.Unlock()
	if !seen[0x0003] || !seen[msgWhatsappPing] {
		t.Errorf("antes do RTP saíram %v; faltou allocate ou ping", seen)
	}
	req := make([]byte, 20)
	binary.BigEndian.PutUint16(req, stun.MsgBindingRequest)
	binary.BigEndian.PutUint32(req[4:], 0x2112A442)
	copy(req[8:], "transacao-01")
	a.send(req)
	c.wait("resposta ao binding", 2*time.Second, func() bool {
		for _, p := range a.packets(relay.RelayPacketStun) {
			if mt, _ := stun.StunMessageType(p); mt == 0x0101 && bytes.Equal(p[8:20], req[8:20]) {
				return true
			}
		}
		return false
	})
}

// Com DTX o celular para de transmitir na pausa. O destino recebe um bloco a cada 60 ms,
// sem parar, e a fala volta inteira depois de cada pausa.
func TestE2EPlaysContinuouslyAcrossDTX(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	silence, err := c.enc.Encode(make([]float32, FrameSamples))
	if err != nil {
		t.Fatal(err)
	}
	seq, ts, words := uint16(65530), uint32(0xFFFFF000), 0 // atravessa a virada dos dois contadores
	for range 3 {
		c.talk(a, seq, ts, 8)
		seq, ts, words = seq+8, ts+8*FrameSamples, words+8
		for range 2 { // pausa: um pacote a cada 7 blocos
			a.send(c.packet(seq, ts, silence))
			seq, ts = seq+1, ts+7*FrameSamples
			time.Sleep(420 * time.Millisecond)
		}
	}
	time.Sleep(400 * time.Millisecond)
	if n := c.sink.loud(); n < words || n > words+6 {
		t.Errorf("%d blocos com voz para %d falados", n, words)
	}
	for i, l := 1, c.sink.levels(); i < len(l)-1; i++ {
		if l[i] < 0.05 && l[i-1] > 0.05 && l[i+1] > 0.05 {
			t.Errorf("corte dentro da fala no bloco %d", i)
		}
	}
	c.sink.mu.Lock()
	for i := 1; i < len(c.sink.at); i++ {
		if gap := c.sink.at[i].Sub(c.sink.at[i-1]); gap > 200*time.Millisecond {
			t.Errorf("destino ficou %v sem bloco", gap)
		}
	}
	c.sink.mu.Unlock()
	if s := c.stats(); s.Lost != 0 || s.Pauses == 0 {
		t.Errorf("pausa contada como perda: %+v", s)
	}
}

func TestE2ELossReorderAndCorruptPacket(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	var held []byte
	for i := range 20 {
		p := c.packet(uint16(i), uint32(i*FrameSamples), c.voice())
		switch i {
		case 8: // perdido
		case 12:
			held = p
		case 13: // chega antes do 12
			a.send(p)
			a.send(held)
		case 15: // adulterado: não autentica
			p[len(p)-6] ^= 0xFF
			a.send(p)
		default:
			a.send(p)
		}
		time.Sleep(60 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	s := c.stats()
	if s.Lost < 2 || s.Concealed < 1 {
		t.Errorf("perda não medida nem coberta: %+v", s)
	}
	if n := c.sink.loud(); n < 17 {
		t.Errorf("só %d de 20 blocos com voz", n)
	}
}

// SAME_PATH_RECONNECT_BACKOFF_MS: queda do servidor não derruba a ligação.
func TestE2EPrimaryRelayDropsAndTheVoiceComesBack(t *testing.T) {
	shortRelayTimers(t, 10*time.Second, 50*time.Millisecond, 100*time.Millisecond)
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	c.talk(a, 0, 0, 6)
	c.wait("voz antes da queda", 2*time.Second, func() bool { return c.sink.loud() >= 5 })
	a.drop()
	c.wait("reconexão", 5*time.Second, func() bool { return a.conns() == 2 })
	ours, before := len(a.packets(relay.RelayPacketRtp)), c.sink.loud()
	c.talk(a, 6, 6*FrameSamples, 8)
	c.wait("voz depois da queda", 3*time.Second, func() bool { return c.sink.loud() >= before+7 })
	if len(a.packets(relay.RelayPacketRtp)) <= ours {
		t.Error("a nossa voz não voltou a sair depois da reconexão")
	}
}

// Servidor que aceita e para de responder também é conexão morta.
func TestE2ESilentRelayIsRedialed(t *testing.T) {
	shortRelayTimers(t, 1500*time.Millisecond, 50*time.Millisecond)
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	a.setMute(true)
	c.wait("troca da conexão muda", 6*time.Second, func() bool { return a.conns() >= 2 })
	a.setMute(false)
	c.talk(a, 0, 0, 6)
	c.wait("voz na conexão nova", 3*time.Second, func() bool { return c.sink.loud() >= 5 })
}

func TestE2ERelayGoneForGoodEndsTheCallAndTellsThePeer(t *testing.T) {
	shortRelayTimers(t, 10*time.Second, 20*time.Millisecond)
	a := newSimRelay(t)
	var gone atomic.Bool
	c := startSimCallWith(t, func(c *simCall) {
		c.eng.c.mediaPacketConn = func(*net.UDPAddr) (net.PacketConn, error) {
			if gone.Load() {
				return nil, net.ErrClosed
			}
			return net.ListenUDP("udp4", nil)
		}
	}, a)
	c.waitConnected()
	gone.Store(true)
	a.drop()
	select {
	case reason := <-c.ended:
		if reason != "media_lost" {
			t.Errorf("motivo = %q", reason)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a ligação ficou aberta sem servidor")
	}
	if n := <-c.nodes; len(n.GetChildren()) == 0 || n.GetChildren()[0].Tag != "terminate" {
		t.Errorf("enviado %v, esperado terminate", n)
	}
}

// O que o outro lado diz que não recebeu sai de novo, idêntico (process_aud_nacks).
func TestE2ENackResendsTheSamePacketAndReportGivesRTT(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.wait("nossa voz", 5*time.Second, func() bool { return len(a.packets(relay.RelayPacketRtp)) >= 5 })
	want := a.packets(relay.RelayPacketRtp)[2]
	copies := func(seq uint16) (n int) {
		for _, p := range a.packets(relay.RelayPacketRtp) {
			if seqOf(p) == seq && bytes.Equal(p, want) {
				n++
			}
		}
		return
	}
	nack := make([]byte, 16)
	nack[0], nack[1] = 0x81, 205
	binary.BigEndian.PutUint16(nack[2:], 3)
	binary.BigEndian.PutUint32(nack[4:], c.ssrc)
	binary.BigEndian.PutUint32(nack[8:], c.selfSSRC())
	binary.BigEndian.PutUint16(nack[12:], seqOf(want))
	c.rtcp(a, nack)
	c.wait("reenvio", 2*time.Second, func() bool { return copies(seqOf(want)) == 2 })
	unknown := append([]byte(nil), nack...)
	binary.BigEndian.PutUint16(unknown[12:], seqOf(want)-500)
	c.rtcp(a, unknown)
	c.wait("contagem do pedido", 2*time.Second, func() bool { return c.stats().NacksIn == 2 })
	if s := c.stats(); s.Resent != 1 {
		t.Errorf("reenviados = %d, só o que ainda temos deve sair", s.Resent)
	}

	// O relatório dele aponta para um relatório nosso de 200 ms atrás.
	sentAt := uint64(time.Now().UnixMilli()) - 200
	ours := rtp.BuildSenderReport(c.selfSSRC(), &rtp.RtcpSenderStats{}, sentAt)
	var cname [rtp.WhatsappRtcpCnameLen]byte
	c.rtcp(a, rtp.BuildSenderReportWithSdesAndReception(c.ssrc, &rtp.RtcpSenderStats{}, sentAt, &cname,
		&rtp.RtcpReceptionReport{Ssrc: c.selfSSRC(), LastSenderReport: binary.BigEndian.Uint32(ours[10:14])}, true))
	c.wait("tempo de ida e volta", 2*time.Second, func() bool { return c.stats().RTT > 0 })
	if rtt := c.stats().RTT; rtt < 195*time.Millisecond || rtt > 500*time.Millisecond {
		t.Errorf("ida e volta = %v, esperado perto de 200 ms", rtt)
	}
}

// Dois quadros num pacote só (0x82), como o WhatsApp manda em rede ruim: toca os dois.
func TestE2EMultiframeEnvelopeIsPlayedWhole(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	for i := range 8 {
		x, y := c.voice(), c.voice()
		if len(x) >= 252 {
			t.Fatal("quadro grande demais para o tamanho de um byte")
		}
		env := append([]byte{0x82, 2, byte(len(x))}, append(append([]byte(nil), x...), y...)...)
		a.send(c.packet(uint16(i), uint32(2*i*FrameSamples), env))
		time.Sleep(120 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	if s := c.stats(); s.Decode.Envelopes != 8 || s.Decode.Concealed != 0 || s.Lost != 0 {
		t.Errorf("medição = %+v", s)
	}
	loud := 0
	for _, v := range c.sink.samples() {
		if v > 0.05 || v < -0.05 {
			loud++
		}
	}
	// Senoide de 0,4: cerca de 90% das amostras passam de 0,05.
	if want := 16 * FrameSamples * 8 / 10; loud < want {
		t.Errorf("%d amostras com voz, esperado ao menos %d", loud, want)
	}
}

// Pacotes gerados pelo próprio codificador do WhatsApp Web, pelo caminho cifrado inteiro.
func TestE2EWhatsAppWebFramesReachTheSink(t *testing.T) {
	for _, tc := range []struct {
		file    string
		samples int
	}{{"wasm_derived_frames.json", FrameSamples}, {"wasm_derived_120ms_frames.json", 2 * FrameSamples}} {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile("mlow/testdata/" + tc.file)
			if err != nil {
				t.Fatal(err)
			}
			var frames []string
			if err := json.Unmarshal(raw, &frames); err != nil {
				t.Fatal(err)
			}
			frames = frames[:min(len(frames), 40)]
			a := newSimRelay(t)
			c := startSimCall(t, a)
			c.waitConnected()
			step := time.Duration(tc.samples) * time.Second / SampleRate
			for i, h := range frames {
				p, err := hex.DecodeString(h)
				if err != nil {
					t.Fatal(err)
				}
				a.send(c.packet(uint16(i), uint32(i*tc.samples), p))
				time.Sleep(step)
			}
			time.Sleep(400 * time.Millisecond)
			s := c.stats()
			if s.Packets != len(frames) || s.Decode.Concealed != 0 || s.Decode.Unsupported != 0 {
				t.Errorf("stats = %+v", s)
			}
			if got := len(c.sink.samples()); got < len(frames)*tc.samples {
				t.Errorf("tocou %d amostras de %d", got, len(frames)*tc.samples)
			}
			if c.sink.loud() == 0 {
				t.Error("nenhum bloco com voz")
			}
		})
	}
}

// Rede oscilando (atraso de 0 a 100 ms): a folga do tocador esconde a oscilação.
func TestE2EJitterDoesNotCutSpeech(t *testing.T) {
	a := newSimRelay(t)
	c := startSimCall(t, a)
	c.waitConnected()
	start := time.Now()
	for i := range 30 {
		p := c.packet(uint16(i), uint32(i*FrameSamples), c.voice())
		late := time.Duration(i*37%101) * time.Millisecond
		time.Sleep(time.Until(start.Add(time.Duration(i)*60*time.Millisecond + late)))
		a.send(p)
	}
	time.Sleep(500 * time.Millisecond)
	first, l := 0, c.sink.levels()
	for first < len(l) && l[first] < 0.05 {
		first++
	}
	// O bloco depois do último pacote é o esmaecimento do fim da fala.
	for i := first; i < first+29; i++ {
		if i >= len(l) || l[i] < 0.2 {
			t.Fatalf("bloco %d de 30 saiu fraco ou mudo no meio da fala", i-first)
		}
	}
	if s := c.stats(); s.Concealed > 1 || s.Late != 0 {
		t.Errorf("a oscilação chegou ao ouvido: %+v", s)
	}
}

// Servidor principal fora desde o começo: a ligação segue pelo próximo que abrir, nos dois sentidos.
func TestE2EUnreachablePrimaryFallsBackToTheNextRelay(t *testing.T) {
	a, b := newSimRelay(t), newSimRelay(t)
	c := startSimCallWith(t, func(c *simCall) {
		c.eng.c.mediaPacketConn = func(to *net.UDPAddr) (net.PacketConn, error) {
			if to.Port == a.addr.Port {
				return nil, net.ErrClosed
			}
			return net.ListenUDP("udp4", nil)
		}
	}, a, b)
	c.wait("nossa voz pelo segundo servidor", 5*time.Second, func() bool { return len(b.packets(relay.RelayPacketRtp)) > 3 })
	c.talk(b, 0, 0, 8)
	c.wait("voz de quem ligou", 3*time.Second, func() bool { return c.sink.loud() >= 7 })
	select {
	case reason := <-c.ended:
		t.Errorf("a ligação caiu: %s", reason)
	default:
	}
}

// Nenhum servidor abre: a ligação termina avisando os dois lados.
func TestE2ENoRelayReachableEndsCleanly(t *testing.T) {
	a, b := newSimRelay(t), newSimRelay(t)
	c := startSimCallWith(t, func(c *simCall) { c.eng.c.mediaPacketConn = failingPacketConn }, a, b)
	select {
	case reason := <-c.ended:
		if reason != "media_lost" {
			t.Errorf("motivo = %q", reason)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ligação presa sem servidor")
	}
	if n := <-c.nodes; n.GetChildren()[0].Tag != "terminate" {
		t.Errorf("enviado %v", n)
	}
}
