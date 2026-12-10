package storage

import (
	"errors"
	"path/filepath"
	"sync"
)

// DirectoryOperation不复制，覆盖一次文件操作和全部真实收尾。
type DirectoryOperation struct {
	mu        sync.Mutex
	self      *DirectoryOperation
	directory *Directory
	closed    bool
	fault     error
}

func (d *Directory) SnapshotDir() string {
	if !d.isInitializedOwner() {
		return ""
	}
	return filepath.Join(d.root, "snapshots")
}

// AcquireOperation 在独占目录资格下登记原生操作，直到真实退出才撤销。
func (d *Directory) AcquireOperation() (*DirectoryOperation, error) {
	if !d.isInitializedOwner() {
		return nil, ErrDurableFileArgument
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, errors.New("目录已关闭")
	}
	if d.poisonErr != nil {
		return nil, d.poisonErr
	}
	if d.operations == ^uint32(0) {
		return nil, errors.New("目录操作数量溢出")
	}
	o := &DirectoryOperation{directory: d}
	o.self = o
	d.operations++
	return o, nil
}

func (o *DirectoryOperation) Close() error {
	if o == nil {
		return nil
	}
	if o.self != o || o.directory == nil {
		return ErrDurableFileArgument
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.fault != nil {
		return o.fault
	}
	if o.closed {
		return nil
	}
	d := o.directory
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.operations == 0 {
		return errors.New("目录操作登记不一致")
	}
	d.operations--
	o.closed = true
	return nil
}

func (o *DirectoryOperation) Freeze(cause error) error {
	if o == nil || o.self != o || o.directory == nil {
		return errors.Join(ErrDurableFileArgument, cause)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return errors.Join(ErrDurableFileArgument, cause, errors.New("已退出操作不能冻结"))
	}
	o.fault = errors.Join(o.fault, ErrDurableFileUnknown, cause)
	d := o.directory
	d.mu.Lock()
	d.poisonErr = errors.Join(d.poisonErr, o.fault)
	d.mu.Unlock()
	return o.fault
}
