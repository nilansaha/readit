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
	"runtime"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	chunkSize = 4 << 20 // 4 MB chunks — sweet spot for zstd parallel compression
	bufSize   = 1 << 20 // 1 MB I/O buffer
)

type compressedChunk struct {
	Index int
	Data  []byte
}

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

	numChunks := int((totalSize + int64(chunkSize) - 1) / int64(chunkSize))
	if numChunks == 0 {
		numChunks = 1
	}
	workers := runtime.NumCPU()
	if workers > numChunks {
		workers = numChunks
	}

	fmt.Printf("uploading %s (%d bytes) → %s | %d chunks, %d compression workers\n",
		filename, totalSize, addr, numChunks, workers)

	start := time.Now()

	// --- Phase 1: Parallel zstd compression ---
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1), // we parallelize at chunk level
	)
	if err != nil {
		log.Fatalf("zstd encoder: %v", err)
	}
	defer enc.Close()

	// Read all chunks and compress in parallel.
	type rawChunk struct {
		Index int
		Data  []byte
	}
	rawChunks := make([]rawChunk, numChunks)
	br := bufio.NewReaderSize(f, bufSize)
	for i := 0; i < numChunks; i++ {
		size := chunkSize
		if remaining := totalSize - int64(i)*int64(chunkSize); remaining < int64(size) {
			size = int(remaining)
		}
		buf := make([]byte, size)
		if _, err := io.ReadFull(br, buf); err != nil {
			log.Fatalf("read chunk %d: %v", i, err)
		}
		rawChunks[i] = rawChunk{Index: i, Data: buf}
	}

	compressed := make([]compressedChunk, numChunks)
	var wg sync.WaitGroup
	sem := make(chan struct{}, workers)

	var compressedTotal int64
	var mu sync.Mutex

	for _, rc := range rawChunks {
		wg.Add(1)
		sem <- struct{}{}
		go func(rc rawChunk) {
			defer wg.Done()
			defer func() { <-sem }()
			dst := enc.EncodeAll(rc.Data, make([]byte, 0, len(rc.Data)/2))
			mu.Lock()
			compressedTotal += int64(len(dst))
			mu.Unlock()
			compressed[rc.Index] = compressedChunk{Index: rc.Index, Data: dst}
		}(rc)
	}
	wg.Wait()
	rawChunks = nil // free memory

	compressTime := time.Since(start)
	ratio := float64(totalSize) / float64(compressedTotal)
	fmt.Printf("compressed in %s (%.1fx ratio, %d → %d bytes)\n",
		compressTime, ratio, totalSize, compressedTotal)

	// --- Phase 2: Send over raw TCP ---
	sendStart := time.Now()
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

	// Write header.
	bw.Write([]byte("RDLN"))
	binary.Write(bw, binary.BigEndian, uint16(len(filename)))
	bw.WriteString(filename)
	binary.Write(bw, binary.BigEndian, uint64(totalSize))
	binary.Write(bw, binary.BigEndian, uint32(numChunks))

	// Write chunks sequentially (already compressed).
	for _, c := range compressed {
		binary.Write(bw, binary.BigEndian, uint32(c.Index))
		binary.Write(bw, binary.BigEndian, uint32(len(c.Data)))
		bw.Write(c.Data)
	}

	// Sentinel.
	binary.Write(bw, binary.BigEndian, uint32(0xFFFFFFFF))
	bw.Flush()

	// Read ACK.
	rbr := bufio.NewReaderSize(conn, 64)
	var status uint8
	var serverBytes uint64
	binary.Read(rbr, binary.BigEndian, &status)
	binary.Read(rbr, binary.BigEndian, &serverBytes)

	sendTime := time.Since(sendStart)
	totalTime := time.Since(start)
	netSpeed := float64(compressedTotal) / sendTime.Seconds() / (1024 * 1024)
	effSpeed := float64(totalSize) / totalTime.Seconds() / (1024 * 1024)

	fmt.Printf("sent in %s (%.1f MB/s wire speed)\n", sendTime, netSpeed)
	fmt.Printf("total: %s (%.1f MB/s effective) | server confirmed %d bytes\n",
		totalTime, effSpeed, serverBytes)
}
