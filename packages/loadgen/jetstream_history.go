package main

import (
	"slices"
)

type frameHistory struct {
	times []int64
	ends  []int
	bytes []byte
}

func (h *frameHistory) append(timeMicros int64, payload []byte) []byte {
	start := len(h.bytes)
	h.bytes = append(h.bytes, payload...)
	h.times = append(h.times, timeMicros)
	h.ends = append(h.ends, len(h.bytes))
	return h.bytes[start:len(h.bytes):len(h.bytes)]
}

func (h *frameHistory) len() int {
	return len(h.times)
}

func (h *frameHistory) frame(position int) sentFrame {
	start := 0
	if position > 0 {
		start = h.ends[position-1]
	}
	end := h.ends[position]
	return sentFrame{timeMicros: h.times[position], payload: h.bytes[start:end:end]}
}

func (h *frameHistory) keepNewest(limit int) {
	first := h.len() - limit
	if first <= 0 {
		return
	}
	base := h.ends[first-1]
	ends := make([]int, 0, 2*limit)
	for _, end := range h.ends[first:] {
		ends = append(ends, end-base)
	}
	h.times = append(make([]int64, 0, 2*limit), h.times[first:]...)
	h.ends = ends
	h.bytes = slices.Clone(h.bytes[base:])
}

func (h *frameHistory) since(cursor int64) []sentFrame {
	first, _ := slices.BinarySearch(h.times, cursor)
	frames := make([]sentFrame, 0, h.len()-first)
	for position := first; position < h.len(); position++ {
		frames = append(frames, h.frame(position))
	}
	return frames
}
