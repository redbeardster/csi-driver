package main

import (
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// FileSystemOps определяет интерфейс для операций с файловой системой
type FileSystemOps interface {
	Mount(source, target, fstype string, flags uintptr, data string) error
	Unmount(target string, flags int) error
	Statfs(path string, stat *unix.Statfs_t) error
	MkdirAll(path string, perm os.FileMode) error
	RemoveAll(path string) error
	Stat(path string) (os.FileInfo, error)
	WriteFile(path string, data []byte, perm os.FileMode) error
}

// RealFileSystem реализует реальные операции с файловой системой
type RealFileSystem struct{}

func (r *RealFileSystem) Mount(source, target, fstype string, flags uintptr, data string) error {
	return unix.Mount(source, target, fstype, flags, data)
}

func (r *RealFileSystem) Unmount(target string, flags int) error {
	return unix.Unmount(target, flags)
}

func (r *RealFileSystem) Statfs(path string, stat *unix.Statfs_t) error {
	return unix.Statfs(path, stat)
}

func (r *RealFileSystem) MkdirAll(path string, perm os.FileMode) error {
	return os.MkdirAll(path, perm)
}

func (r *RealFileSystem) RemoveAll(path string) error {
	return os.RemoveAll(path)
}

func (r *RealFileSystem) Stat(path string) (os.FileInfo, error) {
	return os.Stat(path)
}

func (r *RealFileSystem) WriteFile(path string, data []byte, perm os.FileMode) error {
	return os.WriteFile(path, data, perm)
}

// MockFileSystem реализует mock для тестирования без root привилегий
type MockFileSystem struct {
	mu          sync.RWMutex
	mountPoints map[string]*MountInfo
	files       map[string][]byte
	dirs        map[string]bool

	// Для симуляции ошибок
	MountError   error
	UnmountError error
	StatfsError  error
	MkdirError   error
	RemoveError  error
	StatError    error
	WriteError   error
}

type MountInfo struct {
	Source   string
	Target   string
	FSType   string
	Flags    uintptr
	Data     string
	ReadOnly bool
}

func NewMockFileSystem() *MockFileSystem {
	return &MockFileSystem{
		mountPoints: make(map[string]*MountInfo),
		files:       make(map[string][]byte),
		dirs:        make(map[string]bool),
	}
}

func (m *MockFileSystem) Mount(source, target, fstype string, flags uintptr, data string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.MountError != nil {
		return m.MountError
	}

	// Проверяем, что source существует
	if !m.dirs[source] {
		return syscall.ENOENT
	}

	// Проверяем, что target существует
	if !m.dirs[target] {
		return syscall.ENOENT
	}

	// Проверяем, не смонтирован ли уже
	if _, exists := m.mountPoints[target]; exists {
		return syscall.EBUSY
	}

	m.mountPoints[target] = &MountInfo{
		Source:   source,
		Target:   target,
		FSType:   fstype,
		Flags:    flags,
		Data:     data,
		ReadOnly: (flags & unix.MS_RDONLY) != 0,
	}

	return nil
}

func (m *MockFileSystem) Unmount(target string, flags int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.UnmountError != nil {
		return m.UnmountError
	}

	if _, exists := m.mountPoints[target]; !exists {
		return unix.EINVAL
	}

	delete(m.mountPoints, target)
	return nil
}

func (m *MockFileSystem) Statfs(path string, stat *unix.Statfs_t) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.StatfsError != nil {
		return m.StatfsError
	}

	// Проверяем, что путь существует (либо как директория, либо как mount point)
	if !m.dirs[path] && m.mountPoints[path] == nil {
		return syscall.ENOENT
	}

	// Заполняем mock статистику
	stat.Bsize = 4096
	stat.Blocks = 1000000
	stat.Bfree = 500000
	stat.Bavail = 500000
	stat.Files = 100000
	stat.Ffree = 50000

	return nil
}

func (m *MockFileSystem) MkdirAll(path string, perm os.FileMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.MkdirError != nil {
		return m.MkdirError
	}

	// Создаем все родительские директории
	parts := filepath.SplitList(path)
	current := ""
	for _, part := range parts {
		if part == "" {
			continue
		}
		if current == "" {
			current = part
		} else {
			current = filepath.Join(current, part)
		}
		m.dirs[current] = true
	}
	m.dirs[path] = true

	return nil
}

func (m *MockFileSystem) RemoveAll(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.RemoveError != nil {
		return m.RemoveError
	}

	// Удаляем директорию
	delete(m.dirs, path)

	// Удаляем все файлы в этой директории
	for filePath := range m.files {
		if filepath.Dir(filePath) == path || filePath == path {
			delete(m.files, filePath)
		}
	}

	// Удаляем mount point если есть
	delete(m.mountPoints, path)

	return nil
}

func (m *MockFileSystem) Stat(path string) (os.FileInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.StatError != nil {
		return nil, m.StatError
	}

	// Проверяем существование директории
	if m.dirs[path] {
		return &mockFileInfo{name: filepath.Base(path), isDir: true}, nil
	}

	// Проверяем существование файла
	if _, exists := m.files[path]; exists {
		return &mockFileInfo{name: filepath.Base(path), isDir: false}, nil
	}

	return nil, os.ErrNotExist
}

func (m *MockFileSystem) WriteFile(path string, data []byte, perm os.FileMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.WriteError != nil {
		return m.WriteError
	}

	// Проверяем, что родительская директория существует
	dir := filepath.Dir(path)
	if !m.dirs[dir] {
		return syscall.ENOENT
	}

	m.files[path] = data
	return nil
}

// IsMounted проверяет, смонтирован ли путь
func (m *MockFileSystem) IsMounted(path string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.mountPoints[path]
	return exists
}

// GetMountInfo возвращает информацию о mount point
func (m *MockFileSystem) GetMountInfo(path string) *MountInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.mountPoints[path]
}

// mockFileInfo реализует os.FileInfo для mock'а
type mockFileInfo struct {
	name  string
	isDir bool
}

func (m *mockFileInfo) Name() string       { return m.name }
func (m *mockFileInfo) Size() int64        { return 1024 }
func (m *mockFileInfo) Mode() os.FileMode  { return 0755 }
func (m *mockFileInfo) ModTime() time.Time { return time.Time{} }
func (m *mockFileInfo) IsDir() bool        { return m.isDir }
func (m *mockFileInfo) Sys() interface{}   { return nil }

// Helper функция для создания mock директории
func (m *MockFileSystem) CreateMockDir(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dirs[path] = true
}

// Helper функция для проверки существования файла
func (m *MockFileSystem) FileExists(path string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.files[path]
	return exists
}

// Helper функция для получения содержимого файла
func (m *MockFileSystem) GetFileContent(path string) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	content, exists := m.files[path]
	return content, exists
}
