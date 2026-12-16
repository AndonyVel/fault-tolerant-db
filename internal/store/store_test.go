package store

import (
	"errors"
	"strconv"
	"sync"
	"testing"
)

func TestSetThenGet(t *testing.T) {
	s := New()
	s.Set("cart:user42", "shoes")

	got, err := s.Get("cart:user42")
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	if got != "shoes" {
		t.Errorf("Get = %q, want %q", got, "shoes")
	}
}

func TestSetOverwrites(t *testing.T) {
	s := New()
	s.Set("k", "old")
	s.Set("k", "new")

	got, _ := s.Get("k")
	if got != "new" {
		t.Errorf("Get = %q, want %q", got, "new")
	}
}

func TestGetMissingKey(t *testing.T) {
	s := New()
	_, err := s.Get("missing")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("Get error = %v, want ErrNotFound", err)
	}
}

func TestEmptyValueIsNotMissing(t *testing.T) {
	s := New()
	s.Set("k", "")

	got, err := s.Get("k")
	if err != nil {
		t.Fatalf("Get returned error for a key holding an empty string: %v", err)
	}
	if got != "" {
		t.Errorf("Get = %q, want empty string", got)
	}
}

func TestDelete(t *testing.T) {
	s := New()
	s.Set("k", "v")

	if err := s.Delete("k"); err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}
	if _, err := s.Get("k"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after Delete error = %v, want ErrNotFound", err)
	}
}

func TestDeleteMissingKey(t *testing.T) {
	s := New()
	if err := s.Delete("missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Delete error = %v, want ErrNotFound", err)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := "key" + strconv.Itoa(i)
			s.Set(key, "value")
			if _, err := s.Get(key); err != nil {
				t.Errorf("Get(%q) returned error: %v", key, err)
			}
			if err := s.Delete(key); err != nil {
				t.Errorf("Delete(%q) returned error: %v", key, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestCopyIsIndependent(t *testing.T) {
	s := New()
	s.Set("a", "1")
	s.Set("b", "2")

	snapshot := s.Copy()
	s.Set("a", "changed")
	s.Delete("b")

	if snapshot["a"] != "1" || snapshot["b"] != "2" || len(snapshot) != 2 {
		t.Errorf("copy changed after the store did: %v", snapshot)
	}
	if got := s.Len(); got != 1 {
		t.Errorf("Len = %d, want 1", got)
	}
}
