package ads

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Bounds on one batched data-type lookup; a type larger than typeInfoReserve is
// retried alone with typeSingleReserve.
const (
	maxTypeBatch      = 16
	typeInfoReserve   = 16 * 1024
	typeSingleReserve = 256 * 1024
	typeFetchMaxDepth = 32
)

// needsTypeLookup reports whether decoding dt needs its datatype definition:
// everything except the primitives the codec parses directly.
func needsTypeLookup(dt string) bool {
	if dt == "" || slices.Contains(parseableTypes, dt) {
		return false
	}
	return !strings.HasPrefix(dt, "STRING") && !strings.HasPrefix(dt, "WSTRING")
}

// dataTypesByName fetches datatype definitions by name (0xF011), maxTypeBatch per
// SumReadWrite. Names the PLC does not know come back in missing.
func (c *Client) dataTypesByName(ctx context.Context, names []string) (map[string]SymbolUploadDataType, []string, error) {
	var found map[string]SymbolUploadDataType
	var missing []string
	found = make(map[string]SymbolUploadDataType, len(names))
	for start := 0; start < len(names); start += maxTypeBatch {
		chunk := names[start:min(start+maxTypeBatch, len(names))]
		if err := c.fetchTypes(ctx, chunk, found, &missing); err != nil {
			return found, missing, err
		}
	}
	return found, missing, nil
}

// fetchTypes resolves one chunk, batched when the PLC allows it. A transient
// refusal leaves a type neither found nor missing and is returned at the end.
func (c *Client) fetchTypes(ctx context.Context, names []string, found map[string]SymbolUploadDataType, missing *[]string) error {
	single := names
	var transient error
	if c.capabilities.sumReadWriteState.Load() != 2 {
		items, err := c.typeChunk(ctx, names)
		switch {
		case errors.Is(err, errSumReadWriteUnsupported): // all go one by one
		case err != nil:
			return err
		default:
			single = nil
			for i, it := range items {
				switch {
				case it.code == ReturnCodeNoErrors:
					c.addParsedType(ctx, found, names[i], it.data, missing)
				case it.code == ReturnCodeDeviceInvalidSize:
					single = append(single, names[i])
				case isTransientDeviceCode(it.code):
					transient = coded(CodeSymbolLoadFailed, "LoadDataTypes", fmt.Errorf("datatype %q: %w", names[i], it.code))
				default:
					*missing = append(*missing, names[i])
				}
			}
		}
	}
	for _, name := range single {
		b, err := c.WriteRead(ctx, 0xF011, 0, typeSingleReserve, append([]byte(name), 0))
		switch {
		case err == nil:
			c.addParsedType(ctx, found, name, b, missing)
		case isDeviceVerdict(err):
			*missing = append(*missing, name)
		default:
			return coded(CodeSymbolLoadFailed, "LoadDataTypes", fmt.Errorf("datatype %q: %w", name, err))
		}
	}
	return transient
}

func (c *Client) typeChunk(ctx context.Context, names []string) ([]sumRWItem, error) {
	reqs := make([]sumRWRequest, len(names))
	for i, name := range names {
		reqs[i] = sumRWRequest{group: 0xF011, readLen: typeInfoReserve, name: name}
	}
	return c.sumReadWrite(ctx, reqs, "batch datatype lookup", "fetching datatypes one at a time")
}

// addParsedType decodes one 0xF011 answer; it has the same layout as a bulk
// datatype table entry.
func (c *Client) addParsedType(ctx context.Context, found map[string]SymbolUploadDataType, name string, b []byte, missing *[]string) {
	parsed, err := parseUploadSymbolInfoDataTypes(ctx, b, c.logger)
	if err != nil || len(parsed) == 0 {
		c.logger.Debug("datatype answer did not parse", "type", name, "error", err)
		*missing = append(*missing, name)
		return
	}
	if dt, ok := parsed[name]; ok {
		found[name] = dt
		return
	}
	for key, dt := range parsed { // its own name may differ only in spelling
		if len(parsed) == 1 || symbolKey(key) == symbolKey(name) {
			found[name] = dt
			return
		}
	}
	c.logger.Debug("datatype answer names other types", "type", name, "entries", len(parsed))
	*missing = append(*missing, name)
}

// ensureTypes fetches and links the datatypes syms need; call it before syms
// reach the cache, as Children is read unlocked. An error means try again.
func (sess *Session) ensureTypes(ctx context.Context, syms []*symbol) error {
	gen := sess.epoch()
	sess.cache.lock.Lock()
	queue := sess.unknownTypesLocked(syms)
	sess.cache.lock.Unlock()

	c := sess.client.Load()
	for depth := 0; len(queue) > 0 && depth < typeFetchMaxDepth; depth++ {
		found, missing, err := c.dataTypesByName(ctx, queue)
		next, current := sess.mergeTypes(gen, found, missing)
		if !current {
			return nil // a reload ran meanwhile; these answers may describe the old program
		}
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadDataTypes", err)
		}
		queue = next
	}

	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sess.epoch() != gen {
		return nil
	}
	for _, sym := range syms {
		if len(sym.Children) > 0 {
			continue
		}
		if dt, ok := sess.cache.datatypes[sym.DataType]; ok && !isEnumDataType(&dt) {
			sym.Children = dt.addOffset(ctx, sym, sess.cache.datatypes, sym.Group, sess.logger)
		}
	}
	return nil
}

// mergeTypes adds one round's answers to the cache and lists the member types
// still unknown; not current means a reload replaced the cache meanwhile.
func (sess *Session) mergeTypes(gen uint64, found map[string]SymbolUploadDataType, missing []string) ([]string, bool) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sess.epoch() != gen {
		return nil, false
	}
	if len(found) > 0 {
		// Readers keep the map past the lock (writeToNode): replace it, never edit it.
		dts := make(map[string]SymbolUploadDataType, len(sess.cache.datatypes)+len(found))
		maps.Copy(dts, sess.cache.datatypes)
		maps.Copy(dts, found)
		sess.cache.datatypes = dts
	}
	if sess.cache.missingTypes == nil {
		sess.cache.missingTypes = map[string]bool{}
	}
	for _, name := range missing {
		sess.cache.missingTypes[name] = true
	}
	var next []string
	seen := map[string]bool{}
	for _, dt := range found {
		if isEnumDataType(&dt) {
			continue // enum constants are not members
		}
		for _, child := range dt.Children {
			if sess.typeUnknownLocked(child.DataType) && !seen[child.DataType] {
				seen[child.DataType] = true
				next = append(next, child.DataType)
			}
		}
	}
	return next, true
}

// unknownTypesLocked lists the distinct types of syms that are neither
// primitive, cached, nor known to be missing. Caller holds cache.lock.
func (sess *Session) unknownTypesLocked(syms []*symbol) []string {
	var out []string
	seen := map[string]bool{}
	for _, sym := range syms {
		if len(sym.Children) == 0 && sess.typeUnknownLocked(sym.DataType) && !seen[sym.DataType] {
			seen[sym.DataType] = true
			out = append(out, sym.DataType)
		}
	}
	return out
}

// typeUnknownLocked: caller holds cache.lock.
func (sess *Session) typeUnknownLocked(dt string) bool {
	if !needsTypeLookup(dt) || sess.cache.missingTypes[dt] {
		return false
	}
	_, known := sess.cache.datatypes[dt]
	return !known
}
