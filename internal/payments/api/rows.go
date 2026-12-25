package api

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
)

const (
	maxLine = 16 << 10 // longest row accepted, and all the memory a row can take
	maxName = 200      // bytes of the name of an unknown field that its error repeats
)

// lines splits a stream in lines without ever holding more than one. A line
// that is too long is skipped, not accumulated.
type lines struct {
	r     *bufio.Reader
	n     int64 // number of the last line returned, from 1
	bytes int64
}

func newLines(r io.Reader) *lines { return &lines{r: bufio.NewReaderSize(r, maxLine)} }

var errLongLine = fmt.Errorf("is longer than %d bytes", maxLine)

// next returns a line that is valid until the following call. The error is
// errLongLine, io.EOF, or whatever the stream had.
func (l *lines) next() ([]byte, error) {
	l.n++
	line, err := l.r.ReadSlice('\n')
	l.bytes += int64(len(line))
	if errors.Is(err, bufio.ErrBufferFull) {
		for errors.Is(err, bufio.ErrBufferFull) {
			line, err = l.r.ReadSlice('\n')
			l.bytes += int64(len(line))
		}
		if err == nil || errors.Is(err, io.EOF) {
			return nil, errLongLine
		}
		return nil, err
	}
	if err != nil && (!errors.Is(err, io.EOF) || len(line) == 0) {
		return nil, err
	}
	if l.n == 1 {
		line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf")) // spreadsheets like to add a byte order mark
	}
	return bytes.TrimRight(line, "\r\n"), nil
}

// parser turns one line into an order.
type parser func(line []byte) (order, []fieldError)

type jsonRow struct {
	payments.Request
	Key string `json:"idempotency_key"`
}

func parseJSON(line []byte) (order, []fieldError) {
	var row jsonRow
	if err := httpjson.Unmarshal(bytes.NewReader(line), &row); err != nil {
		return order{}, []fieldError{httpjson.Explain(err)}
	}
	return validated(order{Request: row.Request, key: row.Key})
}

var (
	csvRequired = []string{"merchant_id", "customer_id", "amount", "currency", "method", "country", "device_id"}
	csvOptional = []string{"idempotency_key"}
)

// csvParser reads the header, which names the columns in any order.
func csvParser(header []byte) (parser, error) {
	columns, err := csv.NewReader(bytes.NewReader(header)).Read()
	if err != nil {
		return nil, fmt.Errorf("the first line must be the CSV header: %w", err)
	}
	at := map[string]int{}
	for i, name := range columns {
		if !slices.Contains(csvRequired, name) && !slices.Contains(csvOptional, name) {
			return nil, fmt.Errorf("unknown column %q", name)
		}
		if _, dup := at[name]; dup {
			return nil, fmt.Errorf("column %q appears twice", name)
		}
		at[name] = i
	}
	for _, name := range csvRequired {
		if _, ok := at[name]; !ok {
			return nil, fmt.Errorf("column %q is missing", name)
		}
	}
	return func(line []byte) (order, []fieldError) {
		// A reader per line: a quote that never closes would otherwise make
		// the reader swallow the rest of the file.
		r := csv.NewReader(bytes.NewReader(line))
		r.FieldsPerRecord = len(columns)
		fields, err := r.Read()
		if err != nil {
			var parse *csv.ParseError
			if errors.As(err, &parse) {
				err = parse.Err
			}
			return order{}, []fieldError{{Detail: err.Error()}}
		}
		o := order{Request: payments.Request{MerchantID: fields[at["merchant_id"]], CustomerID: fields[at["customer_id"]], Currency: fields[at["currency"]],
			Method: fields[at["method"]], Country: fields[at["country"]], DeviceID: fields[at["device_id"]]}}
		if i, ok := at["idempotency_key"]; ok {
			o.key = fields[i]
		}
		// Zero is refused below, together with everything else that is wrong.
		o.Amount, _ = strconv.ParseInt(fields[at["amount"]], 10, 64)
		return validated(o)
	}, nil
}

func validated(o order) (order, []fieldError) {
	errs := validate(o.Request)
	if o.key != "" && !keyPattern.MatchString(o.key) {
		errs = append(errs, fieldError{Field: "idempotency_key", Detail: "must have 1 to 200 visible characters"})
	}
	return o, errs
}

func describe(errs []fieldError) string {
	parts := make([]string, len(errs))
	for i, e := range errs {
		parts[i] = strings.TrimSpace(short(e.Field) + " " + e.Detail)
	}
	return strings.Join(parts, "; ")
}

// short makes the name of an unknown field fit to be stored. It comes from the
// file: it may be as long as a row, or have a NUL, which Postgres refuses.
func short(name string) string {
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return unicode.ReplacementChar
		}
		return r
	}, name)
	if len(name) > maxName {
		name = strings.ToValidUTF8(name[:maxName], "") + "..."
	}
	return name
}
