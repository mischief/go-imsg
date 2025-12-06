package imsg // import "github.com/mischief/go-imsg"

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math/bits"
	"net"
	"os"
	"syscall"
)

const (
	MaxImsgSize = 16384
)

// Header is the message header prepended to each [Buf] sent over a [Conn]. It is encoded with [encoding/binary] on the wire.
type Header struct {
	// Type of message.
	Type uint32

	// Length of message, including header.
	Length uint32

	// ID of the peer application.
	PeerID uint32

	// PID of the peer application.
	PID uint32
}

// Buf is a message sent to or received from a peer.
type Buf struct {
	Header
	file *os.File
	bytes.Buffer
}

// SetFile sets or clears the file descriptor associated with [Buf]. If a previous file was set, it is closed.
func (b *Buf) SetFile(f *os.File) {
	if b.file != nil {
		_ = b.file.Close()
	}

	b.file = f
}

// GetFile retrieves the file descriptor from [Buf]. The caller is responsible for closing it.
func (b *Buf) GetFile() *os.File {
	if b.file != nil {
		f := b.file
		b.file = nil
		return f
	}

	return nil
}

// Conn is an imsg connection to a remote peer over a UNIX domain socket.
type Conn struct {
	c   *net.UnixConn
	buf bytes.Buffer

	Pid int
	Max int
}

// NewConn creates a [Conn]. The connection c should be connected to a remote peer via a [net.UnixConn] created with the [syscall.AF_UNIX] family and [syscall.SOCK_STREAM] type.
//
// The caller owns the [net.UnixConn] and should close it when they are done with it.
func NewConn(c *net.UnixConn) *Conn {
	pid := os.Getpid()

	return &Conn{
		c:   c,
		Pid: pid,
		Max: MaxImsgSize,
	}
}

// Create creates a [Buf]. If pid is zero, the pid of the current process is used.
func (c *Conn) Create(msgtype, id uint32, pid int) *Buf {
	p := pid
	if p == 0 {
		p = c.Pid
	}

	return &Buf{
		Header: Header{
			Type:   msgtype,
			PeerID: id,
			PID:    uint32(pid),
		},
	}
}

// Send sends a [Buf] to the peer.
func (c *Conn) Send(b *Buf) error {
	var (
		rights []byte
		out    bytes.Buffer
	)

	defer func() {
		if b.file != nil {
			b.SetFile(nil)
		}
	}()

	if b.file != nil {
		fd := b.file.Fd()
		rights = syscall.UnixRights(int(fd))
	}

	length := binary.Size(b.Header) + b.Len()

	b.Header.Length = uint32(length)

	if err := binary.Write(&out, binary.NativeEndian, &b.Header); err != nil {
		return err
	}

	if _, err := io.Copy(&out, b); err != nil {
		return err
	}

	_, _, err := c.c.WriteMsgUnix(out.Bytes(), rights, nil)

	return err
}

// Compose creates and immediately sends a [Buf] to the connection's peer. If f is non-nil, it is attached to the [Buf] and sent.
func (c *Conn) Compose(msgtype, id uint32, pid int, f *os.File, data []byte) error {
	buf := c.Create(msgtype, id, pid)
	buf.SetFile(f)

	if _, err := buf.Write(data); err != nil {
		return err
	}

	return c.Send(buf)
}

const (
	stateHeader int = iota
	stateData
)

// Recv reads a [Buf] from the peer.
func (c *Conn) Recv() (buf *Buf, err error) {
	var (
		cmsgbufsize = bits.UintSize / 4 // one integer
		cmsgbuf     = make([]byte, syscall.CmsgSpace(cmsgbufsize))
		msgs        []syscall.SocketControlMessage
		rbuf        = &Buf{}
		state       = stateHeader
		remaining   int64
		n, ooblen   int
	)

	defer func() {
		if err != nil && rbuf.file != nil {
			_ = rbuf.file.Close()
		}
	}()

recvloop:
	for {
		c.buf.Grow(c.Max * 2)
		b := c.buf.AvailableBuffer()
		b = b[:cap(b)]

		n, ooblen, _, _, err = c.c.ReadMsgUnix(b, cmsgbuf)

		if err != nil {
			return nil, fmt.Errorf("ReadMsgUnix: %w", err)
		}

		b = b[:n]
		_, err := c.buf.Write(b)
		if err != nil {
			return nil, fmt.Errorf("buf.Write: %w", err)
		}

		cmsgbuf = cmsgbuf[:ooblen]

		msgs, err = syscall.ParseSocketControlMessage(cmsgbuf)
		if err != nil {
			return nil, fmt.Errorf("syscall.ParseSocketControlMessage: %w", err)
		}

		for _, m := range msgs {
			if m.Header.Level != syscall.SOL_SOCKET || m.Header.Type != syscall.SCM_RIGHTS {
				continue
			}

			var fds []int
			fds, err := syscall.ParseUnixRights(&m)
			if err != nil {
				return nil, fmt.Errorf("syscall.ParseUnixRights: %w", err)
			}

			for _, fd := range fds {
				f := os.NewFile(uintptr(fd), "")

				// only accept the first file and close all others
				if rbuf.file == nil {
					rbuf.file = f
				} else {
					_ = f.Close()
				}
			}
		}

		switch state {
		case stateHeader:
			if err := binary.Read(&c.buf, binary.NativeEndian, &rbuf.Header); err != nil {
				return nil, fmt.Errorf("read header: %w", err)
			}

			state = stateData
			remaining = int64(int(rbuf.Header.Length) - binary.Size(&rbuf.Header))

			fallthrough
		case stateData:
			n, err := io.CopyN(rbuf, &c.buf, int64(min(remaining, int64(c.buf.Len()))))
			if err != nil {
				return nil, fmt.Errorf("io.CopyN: %w", err)
			}

			remaining -= n

			if remaining == 0 {
				break recvloop
			}
		default:
			panic("bad state")
		}
	}

	return rbuf, nil
}
