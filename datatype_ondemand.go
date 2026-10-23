package ads

import (
	"context"
	"errors"
	"fmt"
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
func (c *Client) dataTypesByName(ctx context.Context, names []string) (found map[string]SymbolUploadDataType, missing []string, err error) {
	found = make(map[string]SymbolUploadDataType, len(names))
	for start := 0; start < len(names); start += maxTypeBatch {
		chunk := names[start:min(start+maxTypeBatch, len(names))]
		if err := c.fetchTypes(ctx, chunk, found, &missing); err != nil {
			return found, missing, err
		}
	}
	return found, missing, nil
}

// fetchTypes resolves one chunk: batched when the PLC allows it, one by one for
// the rest and for answers larger than the batch reserve.
func (c *Client) fetchTypes(ctx context.Context, names []string, found map[string]SymbolUploadDataType, missing *[]string) error {
	single := names
	if c.capabilities.SumReadWriteStateLoad() != 2 {
		items, err := c.typeChunk(ctx, names)
		switch {
		case errors.Is(err, errSumReadWriteUnsupported): // all go one by one
		case err != nil:
			return err
		default:
			single = nil
			for i, it := range items {
				switch it.code {
				case ReturnCodeNoErrors:
					c.addParsedType(found, names[i], it.data, missing)
				case ReturnCodeDeviceInvalidSize:
					single = append(single, names[i])
				default:
					*missing = append(*missing, names[i])
				}
			}
		}
	}
	for _, name := range single {
		b, err := c.WriteRead(ctx, 0xF011, 0, typeSingleReserve, append([]byte(name), 0))
		var rc ReturnCode
		switch {
		case err == nil:
			c.addParsedType(found, name, b, missing)
		case errors.As(err, &rc):
			*missing = append(*missing, name)
		default:
			return fmt.Errorf("datatype %q: %w", name, err)
		}
	}
	return nil
}

func (c *Client) typeChunk(ctx context.Context, names []string) ([]sumRWItem, error) {
	desc := make([]byte, 0, len(names)*16)
	var payload []byte
	for _, name := range names {
		desc = appendSubRequest(desc, 0xF011, typeInfoReserve, len(name)+1)
		payload = append(append(payload, name...), 0)
	}
	readLen := uint32(len(names) * (8 + typeInfoReserve))
	resp, err := c.WriteRead(ctx, uint32(GroupSumupReadWrite), uint32(len(names)), readLen, append(desc, payload...))
	if err != nil {
		var rc ReturnCode
		if !errors.As(err, &rc) {
			return nil, fmt.Errorf("batch datatype lookup (%d types): %w", len(names), err)
		}
		if c.capabilities.SumReadWriteStateCAS(0, 2) {
			c.logger.Warn("PLC refused SumReadWrite, fetching datatypes one at a time", "error", err)
		}
		return nil, errSumReadWriteUnsupported
	}
	c.capabilities.SumReadWriteStateCAS(0, 1)
	return parseSumRWResponse(resp, len(names))
}

// addParsedType decodes one 0xF011 answer; it has the same layout as a bulk
// datatype table entry.
func (c *Client) addParsedType(found map[string]SymbolUploadDataType, name string, b []byte, missing *[]string) {
	parsed, err := parseUploadSymbolInfoDataTypes(b, c.logger)
	if err != nil || len(parsed) == 0 {
		c.logger.Debug("datatype answer did not parse", "type", name, "error", err)
		*missing = append(*missing, name)
		return
	}
	if dt, ok := parsed[name]; ok {
		found[name] = dt
		return
	}
	for _, dt := range parsed { // one entry; its own name differs only in spelling
		found[name] = dt
	}
}

// ensureTypes fetches the datatypes syms and their members need, breadth-first,
// and links their children, so structs decode without LoadSymbols.
func (sess *Session) ensureTypes(ctx context.Context, syms []*symbol) {
	gen := sess.epoch()
	sess.cache.lock.Lock()
	queue := sess.unknownTypesLocked(syms)
	sess.cache.lock.Unlock()

	c := sess.client.Load()
	for depth := 0; len(queue) > 0 && depth < typeFetchMaxDepth; depth++ {
		found, missing, err := c.dataTypesByName(ctx, queue)
		if err != nil {
			sess.logger.Debug("datatype lookup incomplete", "requested", len(queue), "error", err)
		}
		sess.cache.lock.Lock()
		if sess.epoch() != gen {
			// A reload ran meanwhile; these answers may describe the old program.
			sess.cache.lock.Unlock()
			return
		}
		if sess.cache.datatypes == nil {
			sess.cache.datatypes = map[string]SymbolUploadDataType{}
		}
		if sess.cache.missingTypes == nil {
			sess.cache.missingTypes = map[string]bool{}
		}
		for _, name := range missing {
			sess.cache.missingTypes[name] = true
		}
		var next []string
		seen := map[string]bool{}
		for name, dt := range found {
			sess.cache.datatypes[name] = dt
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
		sess.cache.lock.Unlock()
		if err != nil {
			break
		}
		queue = next
	}

	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sess.epoch() != gen {
		return
	}
	for _, sym := range syms {
		if len(sym.Children) > 0 {
			continue
		}
		if dt, ok := sess.cache.datatypes[sym.DataType]; ok && !isEnumDataType(&dt) {
			sym.Children = dt.addOffset(sym, sess.cache.datatypes, sym.Group, sess.logger)
		}
	}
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
