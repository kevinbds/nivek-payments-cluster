// Command files uses a directory the way a database does.
//
//	files semantics <dir>   prints what the file system answered, to be compared with Linux
//	files write <dir>       checks what a previous run left and keeps writing until it is killed
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

func main() {
	log.SetFlags(0)
	if err := os.Chdir(os.Args[2]); err != nil {
		log.Fatal(err)
	}
	switch os.Args[1] {
	case "semantics":
		semantics()
	case "write":
		log.Fatal(write())
	}
}

// code reduces an error to what every system must agree on.
func code(err error) string {
	var n syscall.Errno
	switch {
	case err == nil:
		return "ok"
	case errors.As(err, &n):
		// The js port writes the same messages with a capital letter.
		return fmt.Sprint(errors.Is(n, os.ErrExist), errors.Is(n, os.ErrNotExist), " ", strings.ToLower(n.Error()))
	default:
		return err.Error()
	}
}

func semantics() {
	show := func(what string, v ...any) { fmt.Println(what+":", fmt.Sprint(v...)) }
	must := func(f *os.File, err error) *os.File {
		if err != nil {
			log.Fatal(err)
		}
		return f
	}

	show("mkdir", code(os.MkdirAll("a/b/c", 0o755)), " again ", code(os.Mkdir("a", 0o755)))
	show("write", code(os.WriteFile("a/one", []byte("first"), 0o644)))
	show("write in a file", code(os.WriteFile("a/one/x", nil, 0o644)))
	show("write nowhere", code(os.WriteFile("no/x", nil, 0o644)))

	old := must(os.Open("a/one"))
	show("write tmp", code(os.WriteFile("a/tmp", []byte("second"), 0o600)))
	show("rename over", code(os.Rename("a/tmp", "a/one")))
	b, err := io.ReadAll(old)
	show("open file after rename over", string(b), code(err), code(old.Close()))
	b, err = os.ReadFile("a/one")
	show("new file", string(b), code(err))

	_, err = os.OpenFile("a/one", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	show("exclusive", code(err))
	_, err = os.OpenFile("a", os.O_RDWR, 0)
	show("open directory to write", code(err))

	f := must(os.OpenFile("log", os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644))
	for i := range 3 {
		_, err = fmt.Fprintf(f, "line %d\n", i)
		show("append", code(err))
	}
	pos, err := f.Seek(-7, io.SeekEnd)
	b, _ = io.ReadAll(f)
	show("seek", pos, code(err), strings.TrimSpace(string(b)))
	show("truncate", code(f.Truncate(3)))
	_, err = f.WriteString("X")
	show("append after truncate", code(err))
	b, err = os.ReadFile("log")
	show("log", string(b), code(err))
	show("sync", code(f.Sync()))

	show("remove open", code(os.Remove("log")))
	_, err = os.Stat("log")
	show("stat removed", code(err))
	n, err := f.WriteAt([]byte("still"), 0)
	show("WriteAt in append mode", n, err != nil)
	_, err = f.Write([]byte("here"))
	st, _ := f.Stat()
	show("write removed", code(err), st.Size())
	show("close", code(f.Close()), " twice ", errors.Is(f.Close(), os.ErrClosed))

	sparse := must(os.Create("sparse"))
	_, err = sparse.WriteAt([]byte("end"), 300_000)
	b, _ = os.ReadFile("sparse")
	show("hole", code(err), len(b), bytes.Count(b, []byte{0}))
	show("grow", code(sparse.Truncate(400_000)))
	b, _ = os.ReadFile("sparse")
	show("grown", len(b), bytes.Count(b, []byte{0}))
	n, err = sparse.ReadAt(make([]byte, 10), 399_995)
	show("read at the end", n, " ", err)
	_ = sparse.Close()

	show("link", code(os.Link("sparse", "hard")), " over ", code(os.Link("sparse", "a/one")))
	show("remove original", code(os.Remove("sparse")))
	st, err = os.Stat("hard")
	show("linked", st.Size(), code(err))

	show("rename directory", code(os.Rename("a", "z")))
	show("rename into itself", code(os.Rename("z", "z/b/c/d")))
	show("rename file over directory", code(os.Rename("hard", "z")))
	show("rename directory over file", code(os.Rename("z", "hard")))
	show("rename missing", code(os.Rename("nothing", "x")))
	show("remove full directory", code(syscall.Rmdir("z")))
	_ = filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
		show("walk", p, " ", d.IsDir(), code(err))
		return nil
	})
	d := must(os.Open("z"))
	names, err := d.Readdirnames(-1)
	show("names", len(names), code(err), " sync ", code(d.Sync()), code(d.Close()))
	show("remove all", code(os.RemoveAll("z")), code(os.RemoveAll("hard")), code(os.RemoveAll("nothing")))
	left, err := os.ReadDir(".")
	show("left", len(left), code(err))
	tmp := must(os.CreateTemp("", "x"))
	_, err = tmp.WriteString("temporary")
	show("temporary", code(err), code(tmp.Close()), code(os.Remove(tmp.Name())))
}

// write appends numbered records to a log and, every few of them, replaces a
// checkpoint with a temporary file, fsync and rename. A number is printed only
// after the write returned, so nothing printed may be missing in the next run.
// It ends with the pod, or with an error.
func write() error {
	next, err := recoverLog()
	if err != nil {
		return err
	}
	fmt.Println("recovered", next)
	f, err := os.OpenFile("log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	for i := next; ; i++ {
		if _, err := f.Write(record(i)); err != nil {
			return err
		}
		fmt.Println("wrote", i)
		if i%7 != 0 {
			continue
		}
		tmp := fmt.Sprintf("checkpoint-%d.tmp", i)
		if err := writeSync(tmp, checkpoint(i)); err != nil {
			return err
		}
		if err := os.Rename(tmp, "checkpoint"); err != nil {
			return err
		}
		fmt.Println("checkpoint", i)
	}
}

func writeSync(name string, b []byte) error {
	f, err := os.Create(name)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return f.Close()
}

// recoverLog checks every record and returns the number of the next one.
func recoverLog() (int, error) {
	f, err := os.Open("log")
	if errors.Is(err, os.ErrNotExist) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	next := 1
	for r := bufio.NewReaderSize(f, 1<<20); ; next++ {
		want := record(next)
		got := make([]byte, len(want))
		if _, err := io.ReadFull(r, got); errors.Is(err, io.EOF) {
			break
		} else if err != nil || !bytes.Equal(got, want) {
			return 0, fmt.Errorf("record %d of the log is broken: %v", next, err)
		}
	}
	b, err := os.ReadFile("checkpoint")
	switch {
	case errors.Is(err, os.ErrNotExist) && next <= 8: // record 7 comes before the first checkpoint
	case err != nil:
		return 0, err
	default:
		at, _, _ := strings.Cut(string(b), "\n")
		n, _ := strconv.Atoi(at)
		if !bytes.Equal(b, checkpoint(n)) {
			return 0, fmt.Errorf("checkpoint %d is broken", n)
		}
		if n > next-1 || n < next-8 {
			return 0, fmt.Errorf("checkpoint %d does not belong with record %d", n, next-1)
		}
		fmt.Println("found checkpoint", n)
	}
	return next, nil
}

// record is number, size and checksum, then a body whose size changes.
func record(n int) []byte {
	body := bytes.Repeat([]byte{byte(n)}, n*977%300)
	b := binary.LittleEndian.AppendUint32(nil, uint32(n))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(body)))
	b = binary.LittleEndian.AppendUint32(b, crc32.ChecksumIEEE(body))
	return append(b, body...)
}

func checkpoint(n int) []byte {
	return []byte(strconv.Itoa(n) + "\n" + strings.Repeat(strconv.Itoa(n)+" ", 10_000))
}
