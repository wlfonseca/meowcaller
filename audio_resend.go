package meowcaller

import "sync"

// sentAudio guarda os últimos pacotes de voz enviados, já cifrados, para repetir o que o
// outro lado disser que não recebeu, como o WhatsApp Web (audio_nacks.cc, process_aud_nacks).
type sentAudio struct {
	mu      sync.Mutex
	packets [128][]byte // 7,7 s; o pedido cobre no máximo 100
}

func (s *sentAudio) add(seq uint16, packet []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot := &s.packets[int(seq)%len(s.packets)]
	*slot = append((*slot)[:0], packet...)
}

func (s *sentAudio) get(seq uint16) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.packets[int(seq)%len(s.packets)]
	if len(p) < 4 || uint16(p[2])<<8|uint16(p[3]) != seq {
		return nil
	}
	return append([]byte(nil), p...)
}
