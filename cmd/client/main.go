package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/klauspost/compress/zstd"
)

const bufSize = 1 << 20 // 1 MB I/O buffer

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <file> [host:port]\n", os.Args[0])
		os.Exit(1)
	}

	filePath := os.Args[1]
	addr := "localhost:9000"
	if len(os.Args) >= 3 {
		addr = os.Args[2]
	}

	f, err := os.Open(filePath)
	if err != nil {
		log.Fatalf("open: %v", err)
	}
	defer f.Close()

	info, _ := f.Stat()
	totalSize := info.Size()
	filename := filepath.Base(filePath)

	fmt.Printf("uploading %s (%d bytes) → %s\n", filename, totalSize, addr)
	start := time.Now()

	// Connect.
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(false)
		tc.SetWriteBuffer(4 << 20)
		tc.SetReadBuffer(4 << 20)
	}

	bw := bufio.NewWriterSize(conn, bufSize)

	// Write header: magic | filename_len | filename | total_size
	bw.Write([]byte("RDLN"))
	binary.Write(bw, binary.BigEndian, uint16(len(filename)))
	bw.WriteString(filename)
	binary.Write(bw, binary.BigEndian, uint64(totalSize))

	// Stream zstd-compressed data directly into the connection.
	enc, err := zstd.NewWriter(bw, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		log.Fatalf("zstd encoder: %v", err)
	}

	written, err := io.Copy(enc, bufio.NewReaderSize(f, bufSize))
	if err != nil {
		log.Fatalf("compress+send: %v", err)
	}
	enc.Close()
	bw.Flush()

	// Read ACK.
	var status uint8
	var serverBytes uint64
	br := bufio.NewReaderSize(conn, 64)
	binary.Read(br, binary.BigEndian, &status)
	binary.Read(br, binary.BigEndian, &serverBytes)

	elapsed := time.Since(start)
	speed := float64(written) / elapsed.Seconds() / (1024 * 1024)
	fmt.Printf("done in %s (%.1f MB/s) | server confirmed %d bytes\n",
		elapsed, speed, serverBytes)
}
