package parquet

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

var errData = errors.New("malformed page")

// appendPacked stores each value in width bits, least significant bit first.
func appendPacked(b []byte, values []uint64, width int) []byte {
	var acc uint64
	n := 0
	for _, v := range values {
		acc |= v << n
		if n+width < 64 {
			n += width
			continue
		}
		b = binary.LittleEndian.AppendUint64(b, acc)
		acc = 0
		if n > 0 {
			acc = v >> (64 - n)
		}
		n += width - 64
	}
	for ; n > 0; n -= 8 {
		b = append(b, byte(acc))
		acc >>= 8
	}
	return b
}

// unpack reads len(dst) values. src may be shorter than a whole word.
func unpack(dst []uint64, src []byte, width int) error {
	if (len(dst)*width+7)/8 > len(src) {
		return errData
	}
	mask := uint64(1)<<width - 1 // all ones when width is 64
	word := func(at int) uint64 {
		if at+8 <= len(src) {
			return binary.LittleEndian.Uint64(src[at:])
		}
		var tail [8]byte
		if at < len(src) {
			copy(tail[:], src[at:])
		}
		return binary.LittleEndian.Uint64(tail[:])
	}
	for i := range dst {
		at, shift := i*width/8, i*width%8
		v := word(at) >> shift
		if shift+width > 64 {
			v |= word(at+8) << (64 - shift)
		}
		dst[i] = v & mask
	}
	return nil
}

// appendHybrid writes the RLE and bit packing hybrid used by definition
// levels and dictionary indexes.
func appendHybrid(b []byte, values []uint64, width int) []byte {
	run := func(i int) int {
		j := i + 1
		for j < len(values) && values[j] == values[i] {
			j++
		}
		return j - i
	}
	repeats := func(i int) bool { // at least 8 equal values from i
		if i+8 > len(values) {
			return false
		}
		for _, v := range values[i+1 : i+8] {
			if v != values[i] {
				return false
			}
		}
		return true
	}
	for i := 0; i < len(values); {
		if repeats(i) || run(i) == len(values)-i {
			n := run(i)
			b = binary.AppendUvarint(b, uint64(n)<<1)
			for k := 0; k < width; k += 8 {
				b = append(b, byte(values[i]>>k))
			}
			i += n
			continue
		}
		// Bit packed groups have 8 values; only the last one may be padded.
		end := i + 8
		for end < len(values) && !repeats(end) {
			end += 8
		}
		b = binary.AppendUvarint(b, uint64(end-i)/8<<1|1)
		last := min(end, len(values))
		whole := i + (last-i)/8*8
		b = appendPacked(b, values[i:whole], width)
		if whole < last {
			var group [8]uint64
			copy(group[:], values[whole:last])
			b = appendPacked(b, group[:], width)
		}
		i = last
	}
	return b
}

func readHybrid(src []byte, n, width int) ([]uint64, error) {
	out := make([]uint64, 0, n)
	for len(out) < n {
		head, used := binary.Uvarint(src)
		if used <= 0 || head>>1 == 0 || head>>1 > 1<<31 {
			return nil, errData
		}
		src = src[used:]
		count := int(head >> 1)
		if head&1 == 0 {
			size := (width + 7) / 8
			if size > len(src) {
				return nil, errData
			}
			var v uint64
			for k := range size {
				v |= uint64(src[k]) << (8 * k)
			}
			if v>>width > 0 {
				return nil, errData // levels are added up to find how many values follow
			}
			src = src[size:]
			for range min(count, n-len(out)) {
				out = append(out, v)
			}
			continue
		}
		size := min(count*width, len(src))
		have := min(count*8, n-len(out))
		at := len(out)
		out = out[:at+have]
		if err := unpack(out[at:], src[:size], width); err != nil {
			return nil, err
		}
		src = src[size:]
	}
	return out, nil
}

const (
	deltaBlock = 128
	deltaMini  = 32
)

// appendDelta writes DELTA_BINARY_PACKED: positions and times that grow by
// small steps take a few bits each. Differences wrap around at the width of
// the column (32 or 64 bits), because readers reject wider packed values.
func appendDelta(b []byte, values []int64, width int) []byte {
	mask := ^uint64(0) >> (64 - width)
	wrap := func(x int64) int64 { return x << (64 - width) >> (64 - width) }
	b = binary.AppendUvarint(b, deltaBlock)
	b = binary.AppendUvarint(b, deltaBlock/deltaMini)
	b = binary.AppendUvarint(b, uint64(len(values)))
	if len(values) == 0 {
		return binary.AppendVarint(b, 0)
	}
	b = binary.AppendVarint(b, values[0])
	var block [deltaBlock]uint64
	for i := 1; i < len(values); {
		n := min(deltaBlock, len(values)-i)
		least := wrap(values[i] - values[i-1])
		for k := range n {
			d := wrap(values[i+k] - values[i+k-1])
			block[k] = uint64(d)
			least = min(least, d)
		}
		clear(block[n:])
		for k := range n {
			block[k] = (block[k] - uint64(least)) & mask
		}
		b = binary.AppendVarint(b, least)
		widths := len(b)
		b = append(b, make([]byte, deltaBlock/deltaMini)...)
		for m := 0; m*deltaMini < n; m++ {
			mini := block[m*deltaMini : (m+1)*deltaMini]
			var all uint64
			for _, v := range mini {
				all |= v
			}
			w := bits.Len64(all)
			b[widths+m] = byte(w)
			b = appendPacked(b, mini, w)
		}
		i += n
	}
	return b
}

// readDelta reads the total values that the page has besides its nulls.
func readDelta(src []byte, total, width int) ([]int64, error) {
	uvarint := func() uint64 {
		v, n := binary.Uvarint(src)
		if n <= 0 {
			src = nil
			return 0
		}
		src = src[n:]
		return v
	}
	size, minis, found := int(uvarint()), int(uvarint()), int(uvarint())
	zigzag := func() int64 { u := uvarint(); return int64(u>>1) ^ -int64(u&1) }
	last := zigzag()
	if found != total {
		return nil, errData
	}
	if total == 0 {
		return nil, nil
	}
	if size <= 0 || size > 1<<16 || minis <= 0 || size%minis != 0 || size/minis%32 != 0 {
		return nil, errData
	}
	out := make([]int64, 1, total)
	out[0] = last
	mini := make([]uint64, size/minis)
	for len(out) < total {
		least := zigzag()
		if len(src) < minis {
			return nil, errData
		}
		widths := src[:minis]
		src = src[minis:]
		for _, w := range widths {
			if len(out) >= total {
				break
			}
			n := len(mini) * int(w) / 8
			if w > 64 || n > len(src) {
				return nil, errData
			}
			if err := unpack(mini, src[:n], int(w)); err != nil {
				return nil, err
			}
			src = src[n:]
			for _, d := range mini[:min(len(mini), total-len(out))] {
				last = (last + least + int64(d)) << (64 - width) >> (64 - width)
				out = append(out, last)
			}
		}
	}
	return out, nil
}
