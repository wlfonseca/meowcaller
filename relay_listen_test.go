package meowcaller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/stun"
)

type fakeRelay struct {
	in   chan []byte
	sent chan []byte
}

func newFakeRelay() *fakeRelay {
	return &fakeRelay{in: make(chan []byte, 8), sent: make(chan []byte, 64)}
}
func (f *fakeRelay) Send(p []byte) (int, error) {
	f.sent <- append([]byte(nil), p...)
	return len(p), nil
}
func (f *fakeRelay) Recv(b []byte) (int, error) {
	p, ok := <-f.in
	if !ok {
		return 0, errors.New("closed")
	}
	return copy(b, p), nil
}
func (f *fakeRelay) BufferedAmount() uint64 { return 0 }
func (f *fakeRelay) Close() error           { return nil }

func recvWithin(t *testing.T, l *relayLink) ([]byte, error) {
	t.Helper()
	type r struct {
		b   []byte
		err error
	}
	c := make(chan r, 1)
	go func() {
		b := make([]byte, 1500)
		n, err := l.Recv(b)
		c <- r{b[:n], err}
	}()
	select {
	case x := <-c:
		return x.b, x.err
	case <-time.After(2 * time.Second):
		t.Fatal("nada chegou")
		return nil, nil
	}
}

func TestVoiceArrivesFromAnyRelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	main, other := newFakeRelay(), newFakeRelay()
	link := newRelayLink(main, nil)
	link.fanIn(ctx)
	heard := make(chan struct{}, 4)
	go pumpListenRelay(ctx, link, other, newGroupRelayAllocateStateWithHBHFEC(nil, []byte("k"), [2]uint32{}), func() { heard <- struct{}{} })

	rtpPkt := append([]byte{0x80, 0x78, 0, 1}, make([]byte, 40)...)
	other.in <- rtpPkt
	if got, err := recvWithin(t, link); err != nil || len(got) != len(rtpPkt) {
		t.Fatalf("voz do relay de escuta: %d bytes, err=%v", len(got), err)
	}
	<-heard
	main.in <- rtpPkt
	if _, err := recvWithin(t, link); err != nil {
		t.Fatal(err)
	}

	if _, err := link.Send([]byte{1}); err != nil || len(main.sent) != 1 || len(other.sent) != 0 {
		t.Fatalf("a nossa voz sai só pelo principal: main=%d other=%d", len(main.sent), len(other.sent))
	}

	close(other.in)
	main.in <- rtpPkt
	if _, err := recvWithin(t, link); err != nil {
		t.Fatalf("queda do relay de escuta não encerra a chamada: %v", err)
	}
	close(main.in)
	if _, err := recvWithin(t, link); err == nil {
		t.Fatal("fim do principal precisa encerrar a leitura")
	}
	cancel()
	if _, err := recvWithin(t, link); err == nil {
		t.Fatal("chamada encerrada sem voz não pode deixar a leitura presa")
	}
}

func TestListenRelayKeepsAllocation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newFakeRelay()
	go keepListenRelay(ctx, f, []byte("ALLOCATE"))
	first := <-f.sent
	if mt, _ := stun.StunMessageType(first); mt != 0x0801 {
		t.Fatalf("primeiro pacote precisa ser o ping, veio %#x", mt)
	}
	select {
	case p := <-f.sent:
		if string(p) != "ALLOCATE" {
			t.Fatalf("esperado allocate, veio %q", p)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("allocate não foi repetido")
	}
}
