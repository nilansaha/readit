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
//   HEADER:  "RDLN" (4) | filename_len (2) | filename (N) | total_size (8) | num_chunks (4)
//   CHUNK:   chunk_index (4) | compressed_len (4) | compressed_data (N)
//   DONE:    sentinel 0xFFFFFFFF (4)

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

	// Tune TCP for throughput.
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(false) // enable Nagle (batch small writes)
		tc.SetReadBuffer(4 << 20)
		tc.SetWriteBuffer(4 << 20)
	}

	br := bufio.NewReaderSize(conn, bufSize)
	bw := bufio.NewWriterSize(conn, bufSize)

	for {
		if err := handleOneUpload(br, bw); err != nil {
			if err != io.EOF {
				log.Printf("conn error: %v", err)
			}
			return
		}
	}
}

func handleOneUpload(br *bufio.Reader, bw *bufio.Writer) error {
	// Read magic.
	var magic [4]byte
	if _, err := io.ReadFull(br, magic[:]); err != nil {
		return err
	}
	if string(magic[:]) != "RDLN" {
		return fmt.Errorf("bad magic: %q", magic)
	}

	// Filename.
	var fnLen uint16
	if err := binary.Read(br, binary.BigEndian, &fnLen); err != nil {
		return err
	}
	fnBuf := make([]byte, fnLen)
	if _, err := io.ReadFull(br, fnBuf); err != nil {
		return err
	}
	filename := filepath.Base(string(fnBuf))

	// Total size + num chunks.
	var totalSize uint64
	var numChunks uint32
	binary.Read(br, binary.BigEndian, &totalSize)
	binary.Read(br, binary.BigEndian, &numChunks)

	log.Printf("receiving %s (%d bytes, %d chunks)", filename, totalSize, numChunks)
	start := time.Now()

	// Create a shared zstd decoder (reusable, goroutine-safe).
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	if err != nil {
		return fmt.Errorf("zstd decoder: %w", err)
	}
	defer dec.Close()

	// Preallocate chunk storage for reassembly.
	chunks := make([][]byte, numChunks)

	for {
		var chunkIdx uint32
		if err := binary.Read(br, binary.BigEndian, &chunkIdx); err != nil {
			return err
		}
		if chunkIdx == 0xFFFFFFFF {
			break // sentinel
		}

		var compLen uint32
		if err := binary.Read(br, binary.BigEndian, &compLen); err != nil {
			return err
		}

		compressed := make([]byte, compLen)
		if _, err := io.ReadFull(br, compressed); err != nil {
			return fmt.Errorf("read chunk %d: %w", chunkIdx, err)
		}

		decompressed, err := dec.DecodeAll(compressed, nil)
		if err != nil {
			return fmt.Errorf("decompress chunk %d: %w", chunkIdx, err)
		}

		if int(chunkIdx) < len(chunks) {
			chunks[chunkIdx] = decompressed
		}
	}

	// Write reassembled file.
	dst, err := os.Create(filepath.Join(uploadDir, filename))
	if err != nil {
		return err
	}
	defer dst.Close()

	dw := bufio.NewWriterSize(dst, bufSize)
	var written int64
	for _, chunk := range chunks {
		n, _ := dw.Write(chunk)
		written += int64(n)
	}
	dw.Flush()

	elapsed := time.Since(start)
	speed := float64(written) / elapsed.Seconds() / (1024 * 1024)
	log.Printf("saved %s: %d bytes in %s (%.1f MB/s)", filename, written, elapsed, speed)

	// Send ACK back: "OK" + written bytes.
	binary.Write(bw, binary.BigEndian, uint8(1)) // status OK
	binary.Write(bw, binary.BigEndian, uint64(written))
	bw.Flush()
	return nil
}
