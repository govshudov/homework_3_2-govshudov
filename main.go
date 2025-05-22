package main

import (
	"bufio"
	"container/heap"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type URLValue struct {
	url   string
	value int64
}

type MinHeap []URLValue

func (h MinHeap) Len() int           { return len(h) }
func (h MinHeap) Less(i, j int) bool { return h[i].value < h[j].value }
func (h MinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *MinHeap) Push(x interface{}) {
	urlValue, ok := x.(URLValue)
	if !ok {
		return
	}

	*h = append(*h, urlValue)
}

func (h *MinHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]

	return x
}

const (
	chunkSize           = 4 * 1024 * 1024
	topN                = 10
	requiredArgs        = 2
	requiredPartsOfLine = 2
)

func main() {
	if len(os.Args) != requiredArgs {
		fmt.Println("Usage: go run main.go <filepath>")
		os.Exit(1)
	}

	filePath := os.Args[1]

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("Error opening file: %v\n", err)
		os.Exit(1)
	}

	defer file.Close()

	h := &MinHeap{}
	heap.Init(h)

	reader := bufio.NewReaderSize(file, chunkSize)
	remaining := ""

	for {
		buf := make([]byte, chunkSize)

		n, err := reader.Read(buf)
		if err != nil && n == 0 {
			break
		}

		data := remaining + string(buf[:n])
		lines := strings.Split(data, "\n")

		for _, line := range lines[:len(lines)-1] {
			processLine(line, h)
		}

		remaining = lines[len(lines)-1]
	}

	if remaining != "" {
		processLine(remaining, h)
	}

	results := make([]string, h.Len())

	for i := h.Len() - 1; i >= 0; i-- {
		item := heap.Pop(h)
		if urlValue, ok := item.(URLValue); ok {
			results[i] = urlValue.url
		}
	}

	for _, url := range results {
		fmt.Println(url)
	}
}

func processLine(line string, h *MinHeap) {
	parts := strings.Fields(line)
	if len(parts) < requiredPartsOfLine {
		return
	}

	url := parts[0]

	value, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return
	}

	if h.Len() < topN || value > (*h)[0].value {
		heap.Push(h, URLValue{url, value})

		if h.Len() > topN {
			heap.Pop(h)
		}
	}
}
