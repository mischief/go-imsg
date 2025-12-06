package imsg

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
)

func Socketpair() (*net.UnixConn, *net.UnixConn, error) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, nil, err
	}

	a, b := os.NewFile(uintptr(fds[0]), "socketpair1"), os.NewFile(uintptr(fds[1]), "socketpair2")

	ac, err := net.FileConn(a)
	if err != nil {
		return nil, nil, err
	}

	acu, ok := ac.(*net.UnixConn)
	if !ok {
		return nil, nil, fmt.Errorf("not a *net.UnixConn")
	}

	bc, err := net.FileConn(b)
	if err != nil {
		return nil, nil, err
	}

	bcu, ok := bc.(*net.UnixConn)
	if !ok {
		return nil, nil, fmt.Errorf("not a *net.UnixConn")
	}

	return acu, bcu, nil
}

func tsocketpair(tb testing.TB) (*net.UnixConn, *net.UnixConn) {
	tb.Helper()

	a, b, err := Socketpair()
	if err != nil {
		tb.Fatalf("socketpair: %s", err)
	}

	tb.Cleanup(func() {
		a.Close()
		b.Close()
	})

	return a, b
}

func TestBasic(t *testing.T) {
	a, b := tsocketpair(t)
	ac, bc := NewConn(a), NewConn(b)

	msg := []byte("poop")

	err := ac.Compose(0, 0, 0, nil, msg)
	if err != nil {
		t.Fatal(err)
	}

	r, err := bc.Recv()
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("header: %+v", r.Header)

	buf, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(buf, msg) {
		t.Fatalf("expected %q, got %q", msg, buf)
	}
}

func TestFDPass(t *testing.T) {
	a, b := tsocketpair(t)
	ac, bc := NewConn(a), NewConn(b)
	pa, pb, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Close()

	if err := ac.Compose(0, 0, 0, pb, nil); err != nil {
		t.Fatal(err)
	}

	r, err := bc.Recv()
	if err != nil {
		t.Fatal(err)
	}

	rb := r.GetFile()
	if rb == nil {
		t.Fatal("expected file")
	}
	defer rb.Close()
}

func BenchmarkConnBytes(b *testing.B) {
	for i := 2; i < 15; i += 2 {
		sz := 1 << i
		sa, sb := tsocketpair(b)
		ac, bc := NewConn(sa), NewConn(sb)
		buf := make([]byte, sz)

		b.Run(fmt.Sprintf("%d", sz), func(b *testing.B) {
			b.SetBytes(int64(sz))
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				if err := ac.Compose(0, 0, 0, nil, buf); err != nil {
					b.Fatal(err)
				}
				r, err := bc.Recv()
				if err != nil {
					b.Fatal(err)
				}
				if r.Len() != len(buf) {
					b.Fatalf("expectd %d, got %d", len(buf), r.Len())
				}
			}
		})
	}
}

func BenchmarkFDPass(b *testing.B) {
	sa, sb := tsocketpair(b)
	ac, bc := NewConn(sa), NewConn(sb)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		pa, pb, err := os.Pipe()
		if err != nil {
			b.Fatal(err)
		}

		if err := ac.Compose(0, 0, 0, pb, nil); err != nil {
			b.Fatal(err)
		}

		r, err := bc.Recv()
		if err != nil {
			b.Fatal(err)
		}

		rb := r.GetFile()
		if rb == nil {
			b.Fatal("expected file")
		}
		rb.Close()

		pa.Close()
	}
}
