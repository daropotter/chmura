package agentcmd

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func openIdentityDirectory(path string) (*os.Root, error) {
	path = filepath.Clean(path)
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("create identity directory: %w", err)
	}
	dir, err := os.OpenRoot(path)
	if err != nil {
		return nil, fmt.Errorf("open identity directory: %w", err)
	}
	info, err := dir.Stat(".")
	if err != nil || info.Mode().Perm()&0o077 != 0 {
		dir.Close()
		return nil, &usageError{errors.New("identity directory requires no group or other permissions")}
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		dir.Close()
		return nil, fmt.Errorf("open identity directory parent: %w", err)
	}
	if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
		dir.Close()
		return nil, fmt.Errorf("sync identity directory parent: %w", err)
	}
	return dir, nil
}

func readPrivateFile(dir *os.Root, name string, maxBytes int) ([]byte, error) {
	info, err := dir.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !privateFile(info) {
		return nil, errors.New("expected a regular file with no group or other permissions")
	}
	file, err := dir.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !privateFile(opened) || !os.SameFile(info, opened) {
		return nil, errors.New("private file changed while opening")
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(maxBytes)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxBytes {
		return nil, errors.New("private file is too large")
	}
	return data, nil
}

func privateFile(info os.FileInfo) bool {
	return info.Mode().IsRegular() && info.Mode().Perm()&0o077 == 0
}

func publishJoinFile(dir *os.Root, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) >= maxJoinFile {
		return errors.New("node identity file is too large")
	}
	staging := ".join-" + rand.Text()
	file, err := dir.OpenFile(staging, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer dir.Remove(staging)
	_, writeErr := file.Write(append(data, '\n'))
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	// The hard link makes a complete file visible without replacing another attempt.
	return dir.Link(staging, name)
}

func syncIdentityDirectory(dir *os.Root) error {
	file, err := dir.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}
