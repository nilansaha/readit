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

const (
	uploadDir = "./uploads"
	bufSize   = 1 << 20 // 1 MB I/O buffer
)

// Wire protocol:
//   HEADER:  "RDLN" (4) | filename_len (2) | filename (N) | total_size (8)
//   BODY:    zstd-compressed stream (until EOF)
//   ACK:     status (1) | written_bytes (8)

func main() {
	if err := os.MkdirAll(uploadDir, 0o755); err != nil {
		log.Fatal(err)
	}

	addr := ":9000"
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("redline server listening on %s (raw TCP, zstd)", addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close()

	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(false)
		tc.SetReadBuffer(4 << 20)
		tc.SetWriteBuffer(4 << 20)
	}

	br := bufio.NewReaderSize(conn, bufSize)
	bw := bufio.NewWriterSize(conn, bufSize)

	// Read magic.
	var magic [4]byte
	if _, err := io.ReadFull(br, magic[:]); err != nil {
		if err != io.EOF {
			log.Printf("read magic: %v", err)
		}
		return
	}
	if string(magic[:]) != "RDLN" {
		log.Printf("bad magic: %q", magic)
		return
	}

	// Filename.
	var fnLen uint16
	if err := binary.Read(br, binary.BigEndian, &fnLen); err != nil {
		log.Printf("read filename len: %v", err)
		return
	}
	fnBuf := make([]byte, fnLen)
	if _, err := io.ReadFull(br, fnBuf); err != nil {
		log.Printf("read filename: %v", err)
		return
	}
	filename := filepath.Base(string(fnBuf))

	// Total size.
	var totalSize uint64
	if err := binary.Read(br, binary.BigEndian, &totalSize); err != nil {
		log.Printf("read total size: %v", err)
		return
	}

	log.Printf("receiving %s (%d bytes)", filename, totalSize)
	start := time.Now()

	// Decompress zstd stream directly to file.
	dec, err := zstd.NewReader(br)
	if err != nil {
		log.Printf("zstd decoder: %v", err)
		return
	}
	defer dec.Close()

	dst, err := os.Create(filepath.Join(uploadDir, filename))
	if err != nil {
		log.Printf("create file: %v", err)
		return
	}
	defer dst.Close()

	dw := bufio.NewWriterSize(dst, bufSize)
	written, err := io.Copy(dw, dec)
	if err != nil {
		log.Printf("decompress+write: %v", err)
		return
	}
	dw.Flush()

	elapsed := time.Since(start)
	speed := float64(written) / elapsed.Seconds() / (1024 * 1024)
	log.Printf("saved %s: %d bytes in %s (%.1f MB/s)", filename, written, elapsed, speed)

	// Send ACK.
	binary.Write(bw, binary.BigEndian, uint8(1))
	binary.Write(bw, binary.BigEndian, uint64(written))
	bw.Flush()
}
