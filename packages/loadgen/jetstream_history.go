package main

import (
	"slices"
)

type historyBlock struct {
	wire   []byte
	times  []int64
	starts []int
	ends   []int
}

type frameHistory struct {
	blocks  []historyBlock
	offsets []int
	count   int
}

func (b historyBlock) appendFramesSince(frames []sentFrame, cursor int64) []sentFrame {
	first, _ := slices.BinarySearch(b.times, cursor)
	for position := first; position < len(b.times); position++ {
		frames = append(frames, b.frame(position))
	}
	return frames
}

func (b historyBlock) frame(position int) sentFrame {
	start, end := b.starts[position], b.ends[position]
	return sentFrame{timeMicros: b.times[position], payload: b.wire[start:end:end]}
}

func (h *frameHistory) appendBlock(block historyBlock) {
	if len(block.times) == 0 {
		return
	}
	h.blocks = append(h.blocks, block)
	h.offsets = append(h.offsets, h.count)
	h.count += len(block.times)
}

func (h *frameHistory) len() int {
	if len(h.blocks) == 0 {
		return 0
	}
	return h.count - h.offsets[0]
}

func (h *frameHistory) frame(position int) sentFrame {
	absolute := h.offsets[0] + position
	index, isExact := slices.BinarySearch(h.offsets, absolute)
	if !isExact {
		index--
	}
	return h.blocks[index].frame(absolute - h.offsets[index])
}

func (h *frameHistory) keepNewest(limit int) {
	dropped := 0
	for dropped < len(h.blocks)-1 && h.count-h.offsets[dropped+1] >= limit {
		dropped++
	}
	h.blocks = slices.Delete(h.blocks, 0, dropped)
	h.offsets = slices.Delete(h.offsets, 0, dropped)
}

func (h *frameHistory) since(cursor int64) []sentFrame {
	var frames []sentFrame
	for _, block := range h.blocks {
		if block.times[len(block.times)-1] < cursor {
			continue
		}
		frames = block.appendFramesSince(frames, cursor)
	}
	return frames
}
