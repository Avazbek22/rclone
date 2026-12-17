package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// WriteFileHandle is an open for write handle on a File
type WriteFileHandle struct {
	baseHandle
	mu          sync.Mutex
	cond        sync.Cond // cond lock for out of sequence writes
	remote      string
	pipeWriter  *io.PipeWriter
	o           fs.Object
	result      chan error
	file        *File
	ctx         context.Context    // the streaming upload runs under this
	cancel      context.CancelFunc // fails the streaming upload, unblocking a stalled write
	offset      int64
	flags       int
	closed      bool // set if handle has been closed
	writeCalled bool // set the first time Write() is called
	opened      bool
	truncated   bool
	closing     atomic.Bool      // set once closing starts, readable without mu
	held        map[int64][]byte // out of sequence writes waiting for the data before them
	heldBytes   int64            // total size of held
	end         int64            // end of the furthest write accepted
	expected    int64            // final size set by Truncate before the data, 0 if unknown
	uploaded    bool             // set once the upload has finished
	uploadErr   error            // result of the finished upload
}

// maxHeldWrite is the most out of sequence data a WriteFileHandle keeps
// in memory while waiting for the data before it.
const maxHeldWrite = 64 * 1024 * 1024

// Check interfaces
var (
	_ io.Writer   = (*WriteFileHandle)(nil)
	_ io.WriterAt = (*WriteFileHandle)(nil)
	_ io.Closer   = (*WriteFileHandle)(nil)
)

func newWriteFileHandle(d *Dir, f *File, remote string, flags int) (*WriteFileHandle, error) {
	if f.IsSymlink() {
		remote += fs.LinkSuffix
	}
	fh := &WriteFileHandle{
		remote: remote,
		flags:  flags,
		result: make(chan error, 1),
		file:   f,
	}
	fh.ctx, fh.cancel = context.WithCancel(f.ctx)
	fh.cond = sync.Cond{L: &fh.mu}
	fh.file.addWriter(fh)
	return fh, nil
}

// returns whether it is OK to truncate the file
func (fh *WriteFileHandle) safeToTruncate() bool {
	return fh.truncated || fh.flags&os.O_TRUNC != 0 || !fh.file.exists()
}

// openPending opens the file if there is a pending open
//
// call with the lock held
func (fh *WriteFileHandle) openPending() (err error) {
	if fh.opened {
		return nil
	}
	if !fh.safeToTruncate() {
		fs.Errorf(fh.remote, "WriteFileHandle: Can't open for write without O_TRUNC on existing file without --vfs-cache-mode >= writes")
		return EPERM
	}
	var pipeReader *io.PipeReader
	pipeReader, fh.pipeWriter = io.Pipe()
	go func() {
		var (
			o   fs.Object
			err error
		)
		// Report the outcome however this ends: if a panic escaped here the
		// process would die, and if it were recovered without reporting then
		// whoever is waiting on the result would wait forever.
		defer func() {
			// Close the pipeReader so the pipeWriter fails with ErrClosedPipe
			_ = pipeReader.Close()
			fh.o = o
			fh.result <- err
		}()
		defer vfscommon.RecoverPanic(fh.remote, &err)
		// Upload under a temporary name and rename it once complete, so
		// an interrupted upload never leaves a short file under the real
		// name.
		uploadRemote := fh.remote
		doMove := fh.file.Fs().Features().Move
		if doMove != nil {
			uploadRemote = partialName(fh.remote)
		}
		// NB Rcat deals with Stats.Transferring, etc.
		o, err = operations.Rcat(fh.ctx, fh.file.Fs(), uploadRemote, pipeReader, time.Now(), nil)
		if err != nil {
			fs.Errorf(fh.remote, "WriteFileHandle.New Rcat failed: %v", err)
			return
		}
		if uploadRemote != fh.remote {
			var moved fs.Object
			moved, err = doMove(fh.ctx, o, fh.remote)
			if err != nil {
				fs.Errorf(fh.remote, "WriteFileHandle: failed to rename %q into place: %v", uploadRemote, err)
				if removeErr := o.Remove(fh.ctx); removeErr != nil {
					fs.Errorf(uploadRemote, "WriteFileHandle: failed to remove: %v", removeErr)
				}
				o = nil
				return
			}
			o = moved
		}
	}()
	fh.file.setSize(0)
	fh.truncated = true
	fh.file.Dir().addObject(fh.file) // make sure the directory has this object in it now
	fh.opened = true
	return nil
}

// partialName returns the temporary name to upload remote under, or
// remote itself if the suffix would take the name past 255 characters
func partialName(remote string) string {
	suffix := "." + random.String(8) + ".partial"
	if utf8.RuneCountInString(path.Base(remote))+len(suffix) > 255 {
		return remote
	}
	return remote + suffix
}

// String converts it to printable
func (fh *WriteFileHandle) String() string {
	if fh == nil {
		return "<nil *WriteFileHandle>"
	}
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.file == nil {
		return "<nil *WriteFileHandle.file>"
	}
	return fh.file.String() + " (w)"
}

// Node returns the Node associated with this - satisfies Noder interface
func (fh *WriteFileHandle) Node() Node {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.file
}

// WriteAt writes len(p) bytes from p to the underlying data stream at offset
// off. It returns the number of bytes written from p (0 <= n <= len(p)) and
// any error encountered that caused the write to stop early. WriteAt must
// return a non-nil error if it returns n < len(p).
//
// If WriteAt is writing to a destination with a seek offset, WriteAt should
// not affect nor be affected by the underlying seek offset.
//
// Clients of WriteAt can execute parallel WriteAt calls on the same
// destination if the ranges do not overlap.
//
// Implementations must not retain p.
func (fh *WriteFileHandle) WriteAt(p []byte, off int64) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.writeAt(p, off)
}

// Implementation of WriteAt - call with lock held
func (fh *WriteFileHandle) writeAt(p []byte, off int64) (n int, err error) {
	// defer log.Trace(fh.remote, "len=%d off=%d", len(p), off)("n=%d, fh.off=%d, err=%v", &n, &fh.offset, &err)
	if fh.closed {
		fs.Errorf(fh.remote, "WriteFileHandle.Write: error: %v", EBADF)
		return 0, ECLOSED
	}
	if fh.uploaded {
		if len(p) == 0 {
			return 0, nil
		}
		fs.Errorf(fh.remote, "WriteFileHandle.Write: can't write after the file reached the size set by Truncate")
		return 0, ESPIPE
	}
	if off > fh.offset && fh.heldBytes+int64(len(p)) <= maxHeldWrite {
		return fh.holdWrite(p, off)
	}
	if fh.offset != off {
		waitSequential("write", fh.remote, &fh.cond, time.Duration(fh.file.VFS().Opt.WriteWait), &fh.offset, off)
	}
	if fh.offset != off {
		fs.Errorf(fh.remote, "WriteFileHandle.Write: can't seek in file without --vfs-cache-mode >= writes")
		return 0, ESPIPE
	}
	if err = fh.openPending(); err != nil {
		return 0, err
	}
	fh.writeCalled = true
	n, err = fh.pipeWriter.Write(p)
	fh.offset += int64(n)
	if err == nil {
		err = fh.writeHeld()
	}
	fh.setEnd(fh.offset)
	if err == nil && fh.expected > 0 && fh.offset >= fh.expected {
		if fh.offset == fh.expected {
			// Finish the upload with the write which completes the file.
			// Windows only closes the handle asynchronously, so this is
			// the last point where the caller waits for the data to be
			// stored and sees an error if it wasn't.
			err = fh.finishUpload(nil)
		}
		fh.expected = 0
	}
	if err != nil {
		fs.Errorf(fh.remote, "WriteFileHandle.Write error: %v", err)
		return 0, err
	}
	// fs.Debugf(fh.remote, "WriteFileHandle.Write OK (%d bytes written)", n)
	fh.cond.Broadcast() // wake everyone up waiting for an in-sequence read
	return n, nil
}

// holdWrite keeps a copy of a write which is ahead of the stream until
// the data before it arrives - call with lock held
//
// Writers such as the Windows Explorer copy engine have several writes
// in flight and they can arrive out of order. WinFsp delivers one write
// to a file at a time, so waiting for the earlier write would only time
// out.
func (fh *WriteFileHandle) holdWrite(p []byte, off int64) (n int, err error) {
	if err = fh.openPending(); err != nil {
		return 0, err
	}
	fh.writeCalled = true
	if fh.held == nil {
		fh.held = make(map[int64][]byte)
	}
	if old, ok := fh.held[off]; ok {
		fh.heldBytes -= int64(len(old))
	}
	fh.held[off] = append([]byte(nil), p...)
	fh.heldBytes += int64(len(p))
	fh.setEnd(off + int64(len(p)))
	return len(p), nil
}

// writeHeld streams the held writes which are now in sequence - call
// with lock held
func (fh *WriteFileHandle) writeHeld() error {
	for {
		p, ok := fh.held[fh.offset]
		if !ok {
			return nil
		}
		delete(fh.held, fh.offset)
		fh.heldBytes -= int64(len(p))
		n, err := fh.pipeWriter.Write(p)
		fh.offset += int64(n)
		if err != nil {
			return err
		}
	}
}

// setEnd records that data up to end has been accepted and reports the
// furthest end as the file size - call with lock held
func (fh *WriteFileHandle) setEnd(end int64) {
	if end > fh.end {
		fh.end = end
	}
	fh.file.setSize(fh.end)
}

// Write writes len(p) bytes from p to the underlying data stream. It returns
// the number of bytes written from p (0 <= n <= len(p)) and any error
// encountered that caused the write to stop early. Write must return a non-nil
// error if it returns n < len(p). Write must not modify the slice data, even
// temporarily.
//
// Implementations must not retain p.
func (fh *WriteFileHandle) Write(p []byte) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	// Since we can't seek, just call WriteAt with the current offset
	return fh.writeAt(p, fh.offset)
}

// WriteString a string to the file
func (fh *WriteFileHandle) WriteString(s string) (n int, err error) {
	return fh.Write([]byte(s))
}

// Offset returns the offset of the file pointer
func (fh *WriteFileHandle) Offset() (offset int64) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.offset
}

// close the file handle returning EBADF if it has been
// closed already.
//
// Must be called with fh.mu held
func (fh *WriteFileHandle) close() (err error) {
	return fh.closeWithError(nil)
}

// closeWithError closes the file handle like close does. If reason is
// non-nil the streaming upload is failed with reason rather than being
// ended normally, so a partially written file is discarded instead of
// being stored as if it were complete.
//
// Must be called with fh.mu held
func (fh *WriteFileHandle) closeWithError(reason error) (err error) {
	if fh.closed {
		return ECLOSED
	}
	fh.closing.Store(true)
	if reason == nil && !fh.uploaded {
		// Fail the upload rather than store a file with a hole in it or
		// shorter than the size the writer set.
		if len(fh.held) > 0 {
			reason = fmt.Errorf("file incomplete: no data at offset %d before %d held writes", fh.offset, len(fh.held))
		} else if fh.expected > fh.offset {
			reason = fmt.Errorf("file incomplete: %d of %d bytes written", fh.offset, fh.expected)
		}
		if reason != nil {
			fs.Errorf(fh.remote, "WriteFileHandle: %v", reason)
		}
	}
	fh.closed = true
	// Release the upload context once the upload has finished
	defer fh.cancel()
	// leave writer open until file is transferred
	defer func() {
		fh.file.delWriter(fh)
	}()
	// If file not opened and not safe to truncate then leave file intact
	if !fh.opened && !fh.safeToTruncate() {
		return nil
	}
	if err = fh.openPending(); err != nil {
		return err
	}
	return fh.finishUpload(reason)
}

// finishUpload ends the streaming upload, failing it with reason if that
// is non-nil, and returns its result. Once finished it returns the same
// result again - call with lock held
func (fh *WriteFileHandle) finishUpload(reason error) (err error) {
	if fh.uploaded {
		return fh.uploadErr
	}
	fh.uploaded = true
	writeCloseErr := fh.pipeWriter.CloseWithError(reason)
	err = <-fh.result
	if err == nil {
		fh.file.setObject(fh.o)
		err = writeCloseErr
	} else {
		if fh.file.getObject() == nil {
			// Remove vfs file entry when no object is present
			_ = fh.file.Remove()
		}
		if reason != nil {
			// The upload's own error is usually just the cancellation
			// the abandon caused - reason is the cause worth reporting.
			err = reason
		}
	}
	fh.uploadErr = err
	return err
}

// Close closes the file
func (fh *WriteFileHandle) Close() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.close()
}

// CloseWithError closes the file handle, abandoning the write.
//
// The streaming upload to the backend is failed with reason rather than
// being ended normally, so the partially written file is discarded
// instead of being stored as if it were complete. A stalled upload is
// interrupted rather than waited for, so this returns promptly even
// when the backend has stopped accepting data. A nil reason is the
// same as Close.
//
// It returns ECLOSED if the handle has already been closed.
func (fh *WriteFileHandle) CloseWithError(reason error) error {
	// Don't let an EOF-like reason be mistaken for a clean end of stream
	// by whatever is reading the other end of the pipe.
	if reason != nil && (errors.Is(reason, io.EOF) || errors.Is(reason, io.ErrUnexpectedEOF)) {
		reason = fmt.Errorf("write aborted: %v", reason)
	}
	if reason != nil {
		// Fail the upload before taking the lock: a write blocked on a
		// stalled upload holds fh.mu, and only failing the upload
		// unblocks it - otherwise the abandon would wait out the
		// backend's timeout (or forever without one).
		fh.cancel()
	}
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.closeWithError(reason)
}

// Flush is called on each close() of a file descriptor. So if a
// filesystem wants to return write errors in close() and the file has
// cached dirty data, this is a good place to write back data and
// return any errors. Since many applications ignore close() errors
// this is not always useful.
//
// NOTE: The flush() method may be called more than once for each
// open(). This happens if more than one file descriptor refers to an
// opened file due to dup(), dup2() or fork() calls. It is not
// possible to determine if a flush is final, so each flush should be
// treated equally. Multiple write-flush sequences are relatively
// rare, so this shouldn't be a problem.
//
// Filesystems shouldn't assume that flush will always be called after
// some writes, or that if will be called at all.
func (fh *WriteFileHandle) Flush() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closed {
		fs.Debugf(fh.remote, "WriteFileHandle.Flush nothing to do")
		return nil
	}
	// fs.Debugf(fh.remote, "WriteFileHandle.Flush")
	// If Write hasn't been called then ignore the Flush - Release
	// will pick it up
	if !fh.writeCalled {
		fs.Debugf(fh.remote, "WriteFileHandle.Flush unwritten handle, writing 0 bytes to avoid race conditions")
		_, err := fh.writeAt([]byte{}, fh.offset)
		return err
	}
	err := fh.close()
	if err != nil {
		fs.Errorf(fh.remote, "WriteFileHandle.Flush error: %v", err)
		//} else {
		// fs.Debugf(fh.remote, "WriteFileHandle.Flush OK")
	}
	return err
}

// Release is called when we are finished with the file handle
//
// It isn't called directly from userspace so the error is ignored by
// the kernel
func (fh *WriteFileHandle) Release() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closed {
		fs.Debugf(fh.remote, "WriteFileHandle.Release nothing to do")
		return nil
	}
	fs.Debugf(fh.remote, "WriteFileHandle.Release closing")
	err := fh.close()
	if err != nil {
		fs.Errorf(fh.remote, "WriteFileHandle.Release error: %v", err)
		//} else {
		// fs.Debugf(fh.remote, "WriteFileHandle.Release OK")
	}
	return err
}

// Stat returns info about the file
func (fh *WriteFileHandle) Stat() (os.FileInfo, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.file, nil
}

// Truncate file to given size
func (fh *WriteFileHandle) Truncate(size int64) (err error) {
	// defer log.Trace(fh.remote, "size=%d", size)("err=%v", &err)
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if size > fh.offset && !fh.uploaded && !fh.closed {
		// Copy engines such as Windows Explorer set the final size
		// before writing the data. Promise that size and finish the
		// upload when the data reaches it.
		fh.expected = size
		fh.setEnd(size)
		return nil
	}
	if size != fh.offset {
		fs.Errorf(fh.remote, "WriteFileHandle: Truncate: Can't change size without --vfs-cache-mode >= writes")
		return EPERM
	}
	// File is correct size
	if fh.expected > 0 {
		// The writer took back the size it set before
		fh.expected = 0
		fh.end = size
		fh.file.setSize(size)
	}
	if size == 0 {
		fh.truncated = true
	}
	return nil
}

// Read reads up to len(p) bytes into p.
func (fh *WriteFileHandle) Read(p []byte) (n int, err error) {
	fs.Errorf(fh.remote, "WriteFileHandle: Read: Can't read and write to file without --vfs-cache-mode >= minimal")
	return 0, EPERM
}

// ReadAt reads len(p) bytes into p starting at offset off in the
// underlying input source. It returns the number of bytes read (0 <=
// n <= len(p)) and any error encountered.
func (fh *WriteFileHandle) ReadAt(p []byte, off int64) (n int, err error) {
	fs.Errorf(fh.remote, "WriteFileHandle: ReadAt: Can't read and write to file without --vfs-cache-mode >= minimal")
	return 0, EPERM
}

// Sync commits the current contents of the file to stable storage. Typically,
// this means flushing the file system's in-memory copy of recently written
// data to disk.
func (fh *WriteFileHandle) Sync() error {
	return nil
}

// Name returns the name of the file from the underlying Object.
func (fh *WriteFileHandle) Name() string {
	return fh.file.String()
}
