package transport

import (
	"bytes"
	"testing"
	"time"

	"mahealget/internal/domain"
)

func TestDeriveKey(t *testing.T) {
	k1 := DeriveKey("secret", "id1")
	k2 := DeriveKey("secret", "id1")
	k3 := DeriveKey("other", "id1")
	if len(k1) != 32 {
		t.Fatalf("key length = %d, want 32", len(k1))
	}
	if !bytes.Equal(k1, k2) {
		t.Fatal("same secret and id produced different keys")
	}
	if bytes.Equal(k1, k3) {
		t.Fatal("different secrets produced identical keys")
	}
}

func TestSealOpenRoundTrip(t *testing.T) {
	key := DeriveKey("secret", "dev")
	plain := []byte(`{"type":"hello"}`)
	sealed, err := Seal(key, plain)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if bytes.Equal(sealed, plain) {
		t.Fatal("ciphertext equals plaintext")
	}
	opened, err := Open(key, sealed)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !bytes.Equal(opened, plain) {
		t.Fatalf("opened = %q, want %q", opened, plain)
	}
}

func TestOpenFailures(t *testing.T) {
	key := DeriveKey("secret", "dev")
	sealed, err := Seal(key, []byte("payload"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	if _, err := Open(DeriveKey("wrong", "dev"), sealed); err == nil {
		t.Fatal("expected error for wrong key")
	}

	tampered := append([]byte(nil), sealed...)
	tampered[len(tampered)-1] ^= 0xff
	if _, err := Open(key, tampered); err == nil {
		t.Fatal("expected error for tampered ciphertext")
	}

	if _, err := Open(key, []byte("short")); err == nil {
		t.Fatal("expected error for short ciphertext")
	}
}

func TestEncryptedPacketRoundTrip(t *testing.T) {
	key := DeriveKey("secret", "dev")
	in := Packet{
		Type:    TypeSnapshot,
		SentAt:  time.Now().UTC().Truncate(time.Millisecond),
		Seq:     42,
		Command: "",
		Snapshot: &domain.Snapshot{
			Host:        "dev",
			Status:      domain.StatusOK,
			CPUUsage:    12.5,
			CPUCount:    8,
			MaxTemp:     49.0,
			LoadAvg:     [3]float64{1, 2, 3},
			CollectedAt: time.Now().UTC().Truncate(time.Millisecond),
		},
	}
	data, err := Encode(in)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	sealed, err := Seal(key, data)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	opened, err := Open(key, sealed)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	out, err := Decode(opened)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if out.Type != in.Type || out.Seq != in.Seq || out.Snapshot == nil || out.Snapshot.Host != "dev" || out.Snapshot.CPUCount != 8 {
		t.Fatalf("decoded packet mismatch: %+v", out)
	}
}
