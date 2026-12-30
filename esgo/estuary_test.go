//go:build linux && (amd64 || arm64 || riscv64)

package esgo

import (
	"bytes"
	"encoding/binary"
	"testing"
)

const tPiece = 1000

var tCfg = &Config{
	ItemLimit:   uint64(tPiece),
	MaxKeyLen:   8,
	MaxValLen:   255,
	AvgItemSize: 255/2 + 1 + 8,
}

type generator struct {
	curr  uint64
	begin uint64
	total uint64
	shift uint8
	val   [255]byte
	key   [8]byte
}

type fixedSource struct {
	total   int
	curr    int
	keyLen  int
	valLen  int
	keyBuf  [8]byte
	valBuf  [255]byte
}

func (s *fixedSource) Reset() {
	s.curr = 0
}

func (s *fixedSource) Total() int {
	return s.total
}

func (s *fixedSource) Get() (key, val []byte) {
	binary.LittleEndian.PutUint64(s.keyBuf[:], uint64(s.curr))
	for i := 0; i < s.valLen; i++ {
		s.valBuf[i] = byte(s.curr + i)
	}
	s.curr++
	return s.keyBuf[:s.keyLen], s.valBuf[:s.valLen]
}

func (g *generator) init(begin, total uint64, shift uint8) {
	g.curr = begin - 1
	g.begin = begin
	g.total = total
	g.shift = shift
}

func (g *generator) Reset() {
	g.curr = g.begin - 1
}

func (g *generator) Total() int {
	return int(g.total)
}

func (g *generator) Get() (key, val []byte) {
	g.curr++
	l := uint8(g.curr) + g.shift
	for i := uint8(0); i < l; i++ {
		g.val[i] = byte(l)
	}
	binary.LittleEndian.PutUint64(g.key[:], g.curr)
	return g.key[:], g.val[:l]
}

func assert(t *testing.T, state bool) {
	if !state {
		t.FailNow()
	}
}

func TestBuildAndRead(t *testing.T) {
	const filename = "tmp.es"

	var src = &generator{}
	src.init(0, tPiece, 5)
	assert(t, Create(filename, tCfg, src) == nil)

	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()
	assert(t, dict.MaxKeyLen() == tCfg.MaxKeyLen)
	assert(t, dict.MaxValLen() == tCfg.MaxValLen)
	assert(t, dict.Item() == tPiece)

	src.Reset()
	for i := 0; i < tPiece; i++ {
		key, val := src.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))
	}
	key := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	_, got := dict.Fetch(key[:])
	assert(t, !got)
}

func TestFetchTo(t *testing.T) {
	const filename = "fetch-to.es"

	var src = &generator{}
	src.init(0, tPiece, 5)
	assert(t, Create(filename, tCfg, src) == nil)

	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()

	src.Reset()
	key, want := src.Get()
	buf := make([]byte, 3, tCfg.MaxValLen)
	got, found := dict.FetchTo(key, buf)
	assert(t, found)
	assert(t, bytes.Equal(want, got))
	assert(t, &got[0] == &buf[0])

	key, want = src.Get()
	got, found = dict.FetchTo(key, make([]byte, 0, 1))
	assert(t, found)
	assert(t, bytes.Equal(want, got))
	assert(t, cap(got) >= len(want))

	missing := [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	got, found = dict.FetchTo(missing[:], buf)
	assert(t, !found)
	assert(t, got == nil)
}

func TestUpdateAtItemLimit(t *testing.T) {
	cfg := *tCfg
	cfg.ItemLimit = 201
	filename := t.TempDir() + "/limit.es"
	src := &fixedSource{total: int(cfg.ItemLimit), keyLen: 8, valLen: 1}
	assert(t, Create(filename, &cfg, src) == nil)
	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()
	assert(t, dict.ItemLimit() == cfg.ItemLimit)

	free := dict.DataFree()
	assert(t, !dict.Update([]byte("new"), []byte("value")))
	assert(t, dict.DataFree() == free)
	src.Reset()
	key, _ := src.Get()
	assert(t, dict.Update(key, []byte("updated")))
	got, ok := dict.Fetch(key)
	assert(t, ok && string(got) == "updated" && dict.Item() == cfg.ItemLimit)
}

func TestUpdate(t *testing.T) {
	const filename = "update.es"

	var src1, src2 = &generator{}, &generator{}
	src1.init(0, tPiece, 5)
	assert(t, Create(filename, tCfg, src1) == nil)

	cfg := &Config{}
	assert(t, Extend(filename, 1, cfg) == nil)
	assert(t, cfg.ItemLimit == tCfg.ItemLimit)
	assert(t, cfg.AvgItemSize > tCfg.AvgItemSize)

	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()

	src1.Reset()
	for i := 0; i < tPiece; i++ {
		key, _ := src1.Get()
		if i%2 != 0 {
			assert(t, dict.Erase(key))
		}
	}

	src2.init(1, tPiece, 10)
	for i := 1; i < tPiece; i++ {
		key, val := src2.Get()
		assert(t, dict.Update(key, val))
	}

	src1.Reset()
	key, val := src1.Get()
	rVal, got := dict.Fetch(key)
	assert(t, got)
	assert(t, bytes.Equal(val, rVal))

	src2.Reset()
	for i := 1; i < tPiece; i++ {
		key, val = src2.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))

		eKey, eVal := src1.Get()
		assert(t, bytes.Equal(key, eKey) && len(eVal) != len(rVal))
		assert(t, dict.Update(eKey, eVal))
	}

	src1.Reset()
	for i := 0; i < tPiece; i++ {
		key, val := src1.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))
	}
}

func TestErase(t *testing.T) {
	const filename = "erase.es"
	assert(t, Create(filename, tCfg, nil) == nil)

	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()

	var src1, src2 = &generator{}, &generator{}
	src1.init(0, tPiece*4, 5)
	src2.init(0, tPiece*3, 10)

	for k := 0; k < 3; k++ {
		for i := 0; i < tPiece; i++ {
			key, val := src1.Get()
			assert(t, dict.Update(key, val))
		}
		for i := 0; i < tPiece; i++ {
			key, _ := src2.Get()
			assert(t, dict.Erase(key))
		}
	}

	for i := 0; i < tPiece; i++ {
		key, val := src1.Get()
		assert(t, dict.Update(key, val))
	}

	src2.Reset()
	for i := 0; i < tPiece*3; i++ {
		key, _ := src2.Get()
		_, got := dict.Fetch(key)
		assert(t, !got)
	}

	src1.init(tPiece*3, tPiece*4, 5)
	for i := 0; i < tPiece; i++ {
		key, val := src1.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))
	}

	src1.Reset()
	src2.Reset()
	for i := 0; i < tPiece/2; i++ {
		key, _ := src1.Get()
		assert(t, dict.Erase(key))
	}
	for i := 0; i < tPiece/2; i++ {
		key, val := src2.Get()
		assert(t, dict.Update(key, val))
	}
	for i := tPiece / 2; i < tPiece; i++ {
		key, _ := src1.Get()
		assert(t, dict.Erase(key))
	}
	src1.init(0, tPiece, 11)
	for i := 0; i < tPiece/2; i++ {
		key, val := src1.Get()
		assert(t, dict.Update(key, val))
	}
	for i := tPiece / 2; i < tPiece; i++ {
		key, val := src2.Get()
		assert(t, dict.Update(key, val))
	}
	src1.Reset()
	src2.Reset()
	for i := tPiece / 2; i < tPiece; i++ {
		key, val := src1.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))
		assert(t, dict.Erase(key))
	}
	for i := tPiece / 2; i < tPiece; i++ {
		key, _ := src2.Get()
		_, got := dict.Fetch(key)
		assert(t, !got)
	}
	for i := tPiece / 2; i < tPiece; i++ {
		key, val := src2.Get()
		rVal, got := dict.Fetch(key)
		assert(t, got)
		assert(t, bytes.Equal(val, rVal))
	}
}

func TestCreateTotalBlockRetry(t *testing.T) {
	cfg := &Config{
		ItemLimit:   200,
		MaxKeyLen:   8,
		MaxValLen:   255,
		AvgItemSize: 2,
	}
	src := &fixedSource{
		total:  50,
		keyLen: 8,
		valLen: 255,
	}

	_, err := create("retry-small.es", cfg, 1, src)
	assert(t, err == errOutOfCapacity)

	src.Reset()
	_, err = create("retry-large.es", cfg, 2000, src)
	assert(t, err == nil)
}

func TestUpdateWrapsBlockCursor(t *testing.T) {
	cfg := &Config{
		ItemLimit:   200,
		MaxKeyLen:   8,
		MaxValLen:   32,
		AvgItemSize: 16,
	}
	filename := t.TempDir() + "/wrap.es"
	assert(t, Create(filename, cfg, nil) == nil)

	dict, err := LoadFile(filename)
	assert(t, err == nil && dict.Valid())
	defer dict.Release()

	key := make([]byte, 8)
	val := make([]byte, 32)
	binary.LittleEndian.PutUint64(key, 1)
	wrapped := false
	for i := 0; i < 1000; i++ {
		for j := range val {
			val[j] = byte(i + j)
		}
		previous := dict.meta.blockCursor
		assert(t, dict.Update(key, val))
		if dict.meta.blockCursor < previous {
			wrapped = true
		}
		got, ok := dict.Fetch(key)
		assert(t, ok)
		assert(t, bytes.Equal(val, got))
	}
	assert(t, wrapped)
}
