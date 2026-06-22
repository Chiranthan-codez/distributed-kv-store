package storage

import "testing"

func TestKVStore_PutThenGet(t *testing.T) {
	kv := NewKVStore()
	if err := kv.Apply(1, Command{Op: OpPut, Key: "a", Value: "1"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	v, found := kv.Get("a")
	if !found || v != "1" {
		t.Fatalf("Get(a) = (%q, %v), want (1, true)", v, found)
	}
}

func TestKVStore_GetMissingKey(t *testing.T) {
	kv := NewKVStore()
	_, found := kv.Get("nope")
	if found {
		t.Fatal("expected found=false for missing key")
	}
}

func TestKVStore_PutOverwrites(t *testing.T) {
	kv := NewKVStore()
	kv.Apply(1, Command{Op: OpPut, Key: "a", Value: "1"})
	kv.Apply(2, Command{Op: OpPut, Key: "a", Value: "2"})
	v, found := kv.Get("a")
	if !found || v != "2" {
		t.Fatalf("Get(a) after overwrite = (%q, %v), want (2, true)", v, found)
	}
}

func TestKVStore_Delete(t *testing.T) {
	kv := NewKVStore()
	kv.Apply(1, Command{Op: OpPut, Key: "a", Value: "1"})
	kv.Apply(2, Command{Op: OpDelete, Key: "a"})
	_, found := kv.Get("a")
	if found {
		t.Fatal("expected key to be gone after delete")
	}
}

func TestKVStore_DeleteMissingKeyIsNoop(t *testing.T) {
	kv := NewKVStore()
	if err := kv.Apply(1, Command{Op: OpDelete, Key: "nope"}); err != nil {
		t.Fatalf("Apply(DELETE nonexistent) should not error: %v", err)
	}
}

func TestKVStore_Dump(t *testing.T) {
	kv := NewKVStore()
	kv.Apply(1, Command{Op: OpPut, Key: "a", Value: "1"})
	kv.Apply(2, Command{Op: OpPut, Key: "b", Value: "2"})

	snapshot := kv.Dump()
	if len(snapshot) != 2 || snapshot["a"] != "1" || snapshot["b"] != "2" {
		t.Fatalf("Dump() = %v, want map[a:1 b:2]", snapshot)
	}

	// Mutating the returned snapshot must not affect the live store.
	snapshot["a"] = "MUTATED"
	v, _ := kv.Get("a")
	if v != "1" {
		t.Fatal("Dump() returned a live reference, not a copy")
	}
}

func TestKVStore_AppliedIndexTracksHighest(t *testing.T) {
	kv := NewKVStore()
	kv.Apply(5, Command{Op: OpPut, Key: "a", Value: "1"})
	kv.Apply(3, Command{Op: OpPut, Key: "b", Value: "2"}) // out-of-order shouldn't regress it
	if got := kv.AppliedIndex(); got != 5 {
		t.Fatalf("AppliedIndex() = %d, want 5", got)
	}
}

func TestCommand_EncodeDecodeRoundTrip(t *testing.T) {
	original := Command{Op: OpPut, Key: "user1", Value: "John"}
	data, err := original.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := DecodeCommand(data)
	if err != nil {
		t.Fatalf("DecodeCommand: %v", err)
	}
	if decoded != original {
		t.Fatalf("round trip mismatch: got %+v, want %+v", decoded, original)
	}
}
