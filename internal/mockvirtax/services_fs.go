package mockvirtax

import (
	"bytes"
	"context"
	"io"
	"path"
	"sort"
	"strings"

	fspb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/control/fs"
	machinepb "github.com/Arag0n1421/vx-k8s/api/gen/virtax/machine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type mockFile struct {
	content []byte
	mode    uint32
	isDir   bool
	modTime *timestamppb.Timestamp
}

type fsService struct {
	fspb.UnimplementedFsServer
	s *Server
}

func cleanGuestPath(raw []byte) (string, error) {
	p := string(raw)
	if p == "" || !strings.HasPrefix(p, "/") {
		return "", status.Errorf(codes.InvalidArgument, "guest path %q must be absolute", p)
	}
	if strings.ContainsRune(p, 0) {
		return "", status.Error(codes.InvalidArgument, "guest path must not contain NUL bytes")
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return "", status.Errorf(codes.InvalidArgument, "guest path %q must not contain '..' traversal", p)
		}
	}
	return path.Clean(p), nil
}

func (f *fsService) entryFor(p string, mf *mockFile) *fspb.Entry {
	t := fspb.EntryType_ENTRY_TYPE_FILE
	if mf.isDir {
		t = fspb.EntryType_ENTRY_TYPE_DIRECTORY
	}
	return &fspb.Entry{
		Name:     []byte(path.Base(p)),
		Path:     []byte(p),
		Type:     t,
		Size:     uint64(len(mf.content)),
		Mode:     mf.mode,
		Modified: mf.modTime,
	}
}

func (f *fsService) Write(stream fspb.Fs_WriteServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil || start.GetMachine() == "" {
		return status.Error(codes.InvalidArgument, "first Fs.Write message must be WriteStart")
	}
	cleanPath, err := cleanGuestPath(start.GetPath())
	if err != nil {
		return err
	}

	var buf bytes.Buffer
	for {
		msg, recvErr := stream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			return recvErr
		}
		if ch := msg.GetChunk(); ch != nil && len(ch.GetBytes()) > 0 {
			buf.Write(ch.GetBytes())
		}
	}
	if start.Size != nil && uint64(buf.Len()) != *start.Size {
		return status.Errorf(codes.InvalidArgument, "size mismatch: declared %d bytes, received %d", *start.Size, buf.Len())
	}

	mode := uint32(0o644)
	if start.Mode != nil {
		mode = *start.Mode
	}

	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	id := normalizeID(start.GetMachine())
	mc, ok := f.s.machines[id]
	if !ok {
		return status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	if mc.GetPhase() != machinepb.Phase_PHASE_RUNNING {
		return status.Errorf(codes.Unavailable, "machine %q has not begun (phase %s): its files cannot be reached yet", id, mc.GetPhase())
	}
	if f.s.machineFiles[id] == nil {
		f.s.machineFiles[id] = make(map[string]*mockFile)
	}
	data := make([]byte, buf.Len())
	copy(data, buf.Bytes())
	mf := &mockFile{
		content: data,
		mode:    mode,
		modTime: timestamppb.Now(),
	}
	f.s.machineFiles[id][cleanPath] = mf
	return stream.SendAndClose(f.entryFor(cleanPath, mf))
}

func (f *fsService) Read(req *fspb.ReadRequest, stream fspb.Fs_ReadServer) error {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return err
	}
	f.s.mu.RLock()
	id := normalizeID(req.GetMachine())
	if _, ok := f.s.machines[id]; !ok {
		f.s.mu.RUnlock()
		return status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	mf, ok := f.s.machineFiles[id][cleanPath]
	if !ok {
		f.s.mu.RUnlock()
		return status.Errorf(codes.NotFound, "no such file %q on machine %q", cleanPath, id)
	}
	if mf.isDir {
		f.s.mu.RUnlock()
		return status.Errorf(codes.InvalidArgument, "%q is a directory", cleanPath)
	}
	entry := f.entryFor(cleanPath, mf)
	data := make([]byte, len(mf.content))
	copy(data, mf.content)
	f.s.mu.RUnlock()

	offset := int(req.GetOffset())
	if offset > len(data) {
		offset = len(data)
	}
	end := len(data)
	if req.Length != nil && offset+int(*req.Length) < end {
		end = offset + int(*req.Length)
	}
	slice := data[offset:end]

	if err := stream.Send(&fspb.Read{Read: &fspb.Read_Entry{Entry: entry}}); err != nil {
		return err
	}
	if len(slice) > 0 {
		if err := stream.Send(&fspb.Read{Read: &fspb.Read_Bytes{Bytes: slice}}); err != nil {
			return err
		}
	}
	return stream.Send(&fspb.Read{Read: &fspb.Read_End{End: &fspb.End{Sent: uint64(len(slice))}}})
}

func (f *fsService) Stat(_ context.Context, req *fspb.StatRequest) (*fspb.Entry, error) {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return nil, err
	}
	f.s.mu.RLock()
	defer f.s.mu.RUnlock()
	id := normalizeID(req.GetMachine())
	mf, ok := f.s.machineFiles[id][cleanPath]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such file %q on machine %q", cleanPath, id)
	}
	return f.entryFor(cleanPath, mf), nil
}

func (f *fsService) List(req *fspb.ListRequest, stream fspb.Fs_ListServer) error {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return err
	}
	prefix := cleanPath
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	f.s.mu.RLock()
	id := normalizeID(req.GetMachine())
	var entries []*fspb.Entry
	for p, mf := range f.s.machineFiles[id] {
		if strings.HasPrefix(p, prefix) && !strings.Contains(strings.TrimPrefix(p, prefix), "/") {
			entries = append(entries, f.entryFor(p, mf))
		}
	}
	f.s.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool { return string(entries[i].GetPath()) < string(entries[j].GetPath()) })
	for _, e := range entries {
		if err := stream.Send(e); err != nil {
			return err
		}
	}
	return nil
}

func (f *fsService) Mkdir(_ context.Context, req *fspb.MkdirRequest) (*fspb.Entry, error) {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return nil, err
	}
	mode := uint32(0o755)
	if req.Mode != nil {
		mode = *req.Mode
	}
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	id := normalizeID(req.GetMachine())
	if _, ok := f.s.machines[id]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such machine %q", id)
	}
	if f.s.machineFiles[id] == nil {
		f.s.machineFiles[id] = make(map[string]*mockFile)
	}
	mf := &mockFile{mode: mode, isDir: true, modTime: timestamppb.Now()}
	f.s.machineFiles[id][cleanPath] = mf
	return f.entryFor(cleanPath, mf), nil
}

func (f *fsService) Remove(_ context.Context, req *fspb.RemoveRequest) (*fspb.RemoveAnswer, error) {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return nil, err
	}
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	id := normalizeID(req.GetMachine())
	files := f.s.machineFiles[id]
	if _, ok := files[cleanPath]; !ok {
		return nil, status.Errorf(codes.NotFound, "no such file %q on machine %q", cleanPath, id)
	}
	delete(files, cleanPath)
	return &fspb.RemoveAnswer{Removed: []byte(cleanPath)}, nil
}

func (f *fsService) Rename(_ context.Context, req *fspb.RenameRequest) (*fspb.Entry, error) {
	from, err := cleanGuestPath(req.GetFrom())
	if err != nil {
		return nil, err
	}
	to, err := cleanGuestPath(req.GetTo())
	if err != nil {
		return nil, err
	}
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	id := normalizeID(req.GetMachine())
	files := f.s.machineFiles[id]
	mf, ok := files[from]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no such file %q on machine %q", from, id)
	}
	if _, exists := files[to]; exists && req.Overwrite != nil && !*req.Overwrite {
		return nil, status.Errorf(codes.AlreadyExists, "destination %q already exists", to)
	}
	delete(files, from)
	files[to] = mf
	return f.entryFor(to, mf), nil
}

func (f *fsService) Realpath(_ context.Context, req *fspb.RealpathRequest) (*fspb.RealpathAnswer, error) {
	cleanPath, err := cleanGuestPath(req.GetPath())
	if err != nil {
		return nil, err
	}
	return &fspb.RealpathAnswer{Path: []byte(cleanPath)}, nil
}

// GetMachineFileForTest returns stored file bytes and mode written via Fs.Write.
func (s *Server) GetMachineFileForTest(machineID, filePath string) (data []byte, mode uint32, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	files := s.machineFiles[normalizeID(machineID)]
	if files == nil {
		return nil, 0, false
	}
	mf, exists := files[path.Clean(filePath)]
	if !exists || mf.isDir {
		return nil, 0, false
	}
	cp := make([]byte, len(mf.content))
	copy(cp, mf.content)
	return cp, mf.mode, true
}
